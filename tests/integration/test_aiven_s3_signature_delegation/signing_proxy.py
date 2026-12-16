#!/usr/bin/env python3
"""SigV4 signing service used by test_aiven_s3_signature_delegation.

AWSAuthV4DelegatedSigner POSTs {"canonicalRequest": "..."} and expects {"signature": "<hex>"}.
The service validates the canonical request the way a policy-enforcing signing service does and
refuses anything it does not understand, so the test fails if ClickHouse sends a request shape
that such a service would reject:

  * the signed headers must include host, x-amz-content-sha256 and x-amz-date, be listed in
    sorted order, and the payload hash must be UNSIGNED-PAYLOAD or a SHA-256 equal to the header;
  * x-amz-date must be within 15 minutes of now;
  * the operation must be one an S3 disk needs (object get/put/head/delete, batch delete,
    multipart upload, list);
  * the request must address the configured bucket, and object keys and list prefixes must stay
    under the configured key prefix;
  * the Host header of the call to this service must carry the port, with IPv6 in brackets.

The canonical request is decoded and encoded again before it is hashed, so the signature only
matches if ClickHouse encodes the path and query exactly once, the way S3 does.

Endpoints:
  POST /sign        -> correct signature for bucket `root`, prefix `data delegated/`
  POST /sign_wrong  -> deliberately wrong signature
  GET  /health      -> "OK"
  GET  /stats       -> {"signed": n, "operations": {...}, "rejected": [reasons]}
"""
import collections
import datetime
import hashlib
import hmac
import http.server
import json
import re
import socket
from urllib.parse import quote, unquote

SECRET = "ClickHouse_Minio_P@ssw0rd"
REGION = "us-east-1"
SERVICE = "s3"
PORT = 8080
BUCKET = "root"
PREFIX = "data delegated/"
MAX_CLOCK_SKEW = datetime.timedelta(minutes=15)
REQUIRED_SIGNED_HEADERS = {"host", "x-amz-content-sha256", "x-amz-date"}
SERVICE_HOST_RE = re.compile(r"^(\[[0-9a-fA-F:]+\]|[^:\[\]]+):[0-9]+$")

signed = 0
operations = collections.Counter()
rejected = []


class Rejected(Exception):
    pass


def _unquote_strict(value: str) -> str:
    try:
        return unquote(value, errors="strict")
    except UnicodeDecodeError:
        raise Rejected(f"invalid percent-encoding: {value!r}")


def _operation(verb: str, key: str, query: dict) -> str:
    flags = {name for name, value in query.items() if value == ""}
    names = set(query)
    if verb == "GET":
        if key and not query:
            return "get_object"
        if not key and not flags and query.get("list-type", "2") == "2":
            return "list_objects"
    elif verb == "HEAD":
        return "head"
    elif verb == "PUT":
        if key and not query:
            return "put_object"
        if key and names == {"uploadId", "partNumber"}:
            return "upload_part"
    elif verb == "POST":
        if key and names == {"uploads"}:
            return "create_multipart_upload"
        if key and names == {"uploadId"}:
            return "complete_multipart_upload"
        if not key and names == {"delete"}:
            return "delete_objects"
    elif verb == "DELETE":
        if key and not query:
            return "delete_object"
        if key and names == {"uploadId"}:
            return "abort_multipart_upload"
    raise Rejected(f"operation not allowed: {verb} key={key!r} query={sorted(names)}")


def _canonicalize_again(canonical_request: str):
    lines = canonical_request.split("\n")
    if len(lines) < 7:
        raise Rejected("canonical request too short")
    verb, encoded_path, encoded_query = lines[0], lines[1], lines[2]
    header_lines, blank, signed_headers, payload_hash = lines[3:-3], lines[-3], lines[-2], lines[-1]
    if blank != "":
        raise Rejected("missing empty line after the headers")

    headers = {}
    for line in header_lines:
        name, sep, value = line.partition(":")
        if not sep or name != name.lower() or name in headers:
            raise Rejected(f"malformed header line: {line!r}")
        headers[name] = value
    if signed_headers != ";".join(sorted(headers)):
        raise Rejected(f"signed headers {signed_headers!r} do not match the header lines")
    missing = REQUIRED_SIGNED_HEADERS - set(headers)
    if missing:
        raise Rejected(f"required headers not signed: {sorted(missing)}")
    if payload_hash != "UNSIGNED-PAYLOAD" and not re.fullmatch(r"[0-9a-f]{64}", payload_hash):
        raise Rejected(f"unsupported payload hash: {payload_hash!r}")
    if headers["x-amz-content-sha256"] != payload_hash:
        raise Rejected("payload hash differs from x-amz-content-sha256")

    try:
        request_time = datetime.datetime.strptime(headers["x-amz-date"], "%Y%m%dT%H%M%SZ").replace(
            tzinfo=datetime.timezone.utc
        )
    except ValueError:
        raise Rejected(f"invalid x-amz-date: {headers['x-amz-date']!r}")
    if abs(datetime.datetime.now(datetime.timezone.utc) - request_time) > MAX_CLOCK_SKEW:
        raise Rejected("x-amz-date too far from now")

    if verb not in {"GET", "HEAD", "PUT", "POST", "DELETE"}:
        raise Rejected(f"invalid verb: {verb!r}")
    path = _unquote_strict(encoded_path)
    if not path.startswith("/") or ".." in path.split("/"):
        raise Rejected(f"invalid path: {path!r}")
    query = {}
    for pair in filter(None, encoded_query.split("&")):
        name, _, value = pair.partition("=")
        query[_unquote_strict(name)] = _unquote_strict(value)

    bucket, _, key = path.lstrip("/").partition("/")
    if bucket != BUCKET:
        raise Rejected(f"bucket not allowed: {bucket!r}")
    operation = _operation(verb, key, query)
    # Batch delete names its keys in the body, which the canonical request only covers by hash.
    if operation != "delete_objects":
        object_name = query.get("prefix", "") if operation == "list_objects" else key
        if not object_name.startswith(PREFIX):
            raise Rejected(f"outside the key prefix: {object_name!r}")

    rebuilt = "\n".join(
        [
            verb,
            quote(path, safe="/"),
            "&".join(f"{quote(k, safe='')}={quote(v, safe='')}" for k, v in sorted(query.items())),
            *[f"{name}:{headers[name]}" for name in sorted(headers)],
            "",
            signed_headers,
            payload_hash,
        ]
    )
    return rebuilt, headers["x-amz-date"], operation


def _hmac(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _signature(canonical_request: str, amz_date: str) -> str:
    simple_date = amz_date[:8]
    scope = f"{simple_date}/{REGION}/{SERVICE}/aws4_request"
    canonical_hash = hashlib.sha256(canonical_request.encode("utf-8")).hexdigest()
    string_to_sign = f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{canonical_hash}"
    key = ("AWS4" + SECRET).encode("utf-8")
    for part in (simple_date, REGION, SERVICE, "aws4_request"):
        key = _hmac(key, part)
    return hmac.new(key, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def _reply(self, status: int, body: bytes, content_type: str = "application/json"):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/health":
            self._reply(200, b"OK", "text/plain")
        elif self.path == "/stats":
            stats = {"signed": signed, "operations": dict(operations), "rejected": rejected}
            self._reply(200, json.dumps(stats).encode("utf-8"))
        else:
            self._reply(404, b"not found", "text/plain")

    def do_POST(self):
        global signed
        length = int(self.headers.get("Content-Length", 0))
        payload = json.loads(self.rfile.read(length).decode("utf-8"))

        if self.path == "/sign_wrong":
            self._reply(200, json.dumps({"signature": "00" * 32}).encode("utf-8"))
            return
        if self.path != "/sign":
            self._reply(404, b"not found", "text/plain")
            return

        try:
            host = self.headers.get("Host", "")
            if not SERVICE_HOST_RE.match(host):
                raise Rejected(f"malformed Host header of the signing call: {host!r}")
            canonical_request, amz_date, operation = _canonicalize_again(payload["canonicalRequest"])
        except Rejected as e:
            rejected.append(str(e))
            self._reply(400, json.dumps({"detail": str(e)}).encode("utf-8"))
            return

        signed += 1
        operations[operation] += 1
        self._reply(200, json.dumps({"signature": _signature(canonical_request, amz_date)}).encode("utf-8"))


class DualStackServer(http.server.HTTPServer):
    address_family = socket.AF_INET6

    def server_bind(self):
        self.socket.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
        super().server_bind()


if __name__ == "__main__":
    httpd = DualStackServer(("::", PORT), Handler)
    try:
        httpd.serve_forever()
    finally:
        httpd.server_close()
