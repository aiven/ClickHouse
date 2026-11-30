#!/usr/bin/env python3
"""Shared Key signing service used by test_aiven_azure_signature_delegation.

AzureDelegatedKeyPolicy POSTs {"stringToSign": "..."} and expects {"signature": "<base64>"}.
The service validates the string to sign the way a policy-enforcing signing service does and
refuses anything it does not understand, so the test fails if ClickHouse sends a request that
such a service would reject:

  * x-ms-date must be present, in RFC 1123 format, and within 15 minutes of now;
  * the account must be the Azurite account, and the request must address the configured
    container, with blob names and list prefixes under the configured prefix;
  * the operation must be a blob operation a disk needs (get, properties, metadata, put blob,
    put block, put block list, delete blob, list blobs); container requests and batches are refused;
  * the Host header of the call to this service must carry the port, with IPv6 in brackets.

The string to sign is parsed and serialized again before it is signed, so the signature only
matches if ClickHouse builds it in canonical form.

The same process forwards [::1]:BLOB_PORT to Azurite, which listens on IPv4 only, so that the
disk reaches the storage over an IPv6 URL.

Usage: signing_proxy.py <azurite host> <azurite port>

Endpoints:
  POST /sign        -> correct signature
  POST /sign_wrong  -> well-formed but wrong signature
  POST /malformed   -> a value that is not a signature
  GET  /health      -> "OK"
  GET  /stats       -> {"signed": n, "operations": {...}, "rejected": [reasons]}
"""
import base64
import collections
import datetime
import hashlib
import hmac
import http.server
import json
import re
import socket
import socketserver
import sys
import threading

# Azurite well-known development account (public constant, not a secret).
ACCOUNT_NAME = "devstoreaccount1"
ACCOUNT_KEY = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
PORT = 8080
BLOB_PORT = 10000
CONTAINER = "delegated"
PREFIX = "tiered/"
MAX_CLOCK_SKEW = datetime.timedelta(minutes=15)
DATE_FORMAT = "%a, %d %b %Y %H:%M:%S GMT"
BARE_HEADERS = (
    "content-encoding",
    "content-language",
    "content-length",
    "content-md5",
    "content-type",
    "date",
    "if-modified-since",
    "if-match",
    "if-none-match",
    "if-unmodified-since",
    "range",
)
SERVICE_HOST_RE = re.compile(r"^(\[[0-9a-fA-F:]+\]|[^:\[\]]+):[0-9]+$")

signed = 0
operations = collections.Counter()
rejected = []


class Rejected(Exception):
    pass


def _operation(verb: str, blob: str, query: dict, ms_headers: dict) -> str:
    comp = query.get("comp")
    restype = query.get("restype")
    if verb == "GET" and not blob and comp == "list" and restype == "container":
        return "list_blobs"
    if blob and restype is None:
        if verb == "GET" and comp is None:
            return "get_blob"
        if verb == "GET" and comp in ("metadata", "blocklist"):
            return f"get_{comp}"
        if verb == "HEAD" and comp is None:
            return "get_properties"
        if verb == "PUT" and comp == "block" and "blockid" in query:
            return "put_block"
        if verb == "PUT" and comp == "blocklist":
            return "put_block_list"
        if verb == "PUT" and comp is None and "x-ms-blob-type" in ms_headers:
            return "put_blob"
        if verb == "DELETE" and comp is None:
            return "delete_blob"
    raise Rejected(f"operation not allowed: {verb} blob={blob!r} query={sorted(query)}")


def _parse(string_to_sign: str):
    lines = string_to_sign.split("\n")
    if len(lines) < 13:
        raise Rejected("string to sign too short")
    verb = lines[0]
    if verb not in {"DELETE", "GET", "HEAD", "POST", "PUT"}:
        raise Rejected(f"invalid verb: {verb!r}")
    bare_headers = dict(zip(BARE_HEADERS, lines[1:12]))

    ms_headers = {}
    resource = None
    query = {}
    for line in lines[12:]:
        if resource is None:
            if line.startswith("x-ms-"):
                name, _, value = line.partition(":")
                ms_headers[name] = value
            else:
                resource = line
        else:
            name, sep, value = line.partition(":")
            if not sep:
                raise Rejected(f"malformed query line: {line!r}")
            query[name] = value
    if resource is None:
        raise Rejected("missing canonicalized resource")

    if "x-ms-date" not in ms_headers:
        raise Rejected("x-ms-date not signed")
    try:
        request_time = datetime.datetime.strptime(ms_headers["x-ms-date"], DATE_FORMAT).replace(
            tzinfo=datetime.timezone.utc
        )
    except ValueError:
        raise Rejected(f"invalid x-ms-date: {ms_headers['x-ms-date']!r}")
    if request_time.strftime(DATE_FORMAT) != ms_headers["x-ms-date"]:
        raise Rejected(f"invalid x-ms-date: {ms_headers['x-ms-date']!r}")
    if abs(datetime.datetime.now(datetime.timezone.utc) - request_time) > MAX_CLOCK_SKEW:
        raise Rejected("x-ms-date too far from now")

    # Azurite is addressed path-style, so the account appears twice: /account/account/container/blob.
    parts = resource.split("/")
    if len(parts) < 4 or parts[0] != "" or parts[1] != ACCOUNT_NAME or parts[2] != ACCOUNT_NAME or ".." in parts:
        raise Rejected(f"invalid canonicalized resource: {resource!r}")
    if parts[3] != CONTAINER:
        raise Rejected(f"container not allowed: {parts[3]!r}")
    blob = "/".join(parts[4:])

    operation = _operation(verb, blob, query, ms_headers)
    object_name = query.get("prefix", "") if operation == "list_blobs" else blob
    if not object_name.startswith(PREFIX):
        raise Rejected(f"outside the prefix: {object_name!r}")

    rebuilt = "\n".join(
        [
            verb,
            *[bare_headers[name] for name in BARE_HEADERS],
            *[f"{name}:{ms_headers[name]}" for name in sorted(ms_headers)],
            resource,
            *[f"{name}:{query[name]}" for name in sorted(query)],
        ]
    )
    return rebuilt, operation


def _signature(string_to_sign: str) -> str:
    digest = hmac.new(base64.b64decode(ACCOUNT_KEY), string_to_sign.encode("utf-8"), hashlib.sha256).digest()
    return base64.b64encode(digest).decode("utf-8")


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
            self._reply(200, json.dumps({"signature": base64.b64encode(b"\x00" * 32).decode()}).encode("utf-8"))
            return
        if self.path == "/malformed":
            self._reply(200, json.dumps({"signature": "<html>not a signature</html>"}).encode("utf-8"))
            return
        if self.path != "/sign":
            self._reply(404, b"not found", "text/plain")
            return

        try:
            host = self.headers.get("Host", "")
            if not SERVICE_HOST_RE.match(host):
                raise Rejected(f"malformed Host header of the signing call: {host!r}")
            string_to_sign, operation = _parse(payload["stringToSign"])
        except Rejected as e:
            rejected.append(str(e))
            self._reply(400, json.dumps({"detail": str(e)}).encode("utf-8"))
            return

        signed += 1
        operations[operation] += 1
        self._reply(200, json.dumps({"signature": _signature(string_to_sign)}).encode("utf-8"))


class DualStackServer(http.server.ThreadingHTTPServer):
    address_family = socket.AF_INET6

    def server_bind(self):
        self.socket.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
        super().server_bind()


def _pipe(source: socket.socket, target: socket.socket):
    try:
        while data := source.recv(65536):
            target.sendall(data)
    except OSError:
        pass
    finally:
        for s in (source, target):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


def _forward_blob_traffic(target_host: str, target_port: int):
    class ForwardHandler(socketserver.BaseRequestHandler):
        def handle(self):
            upstream = socket.create_connection((target_host, target_port))
            reverse = threading.Thread(target=_pipe, args=(upstream, self.request), daemon=True)
            reverse.start()
            _pipe(self.request, upstream)
            reverse.join()
            upstream.close()

    class Server(socketserver.ThreadingTCPServer):
        address_family = socket.AF_INET6
        allow_reuse_address = True
        daemon_threads = True

    Server(("::1", BLOB_PORT), ForwardHandler).serve_forever()


if __name__ == "__main__":
    threading.Thread(target=_forward_blob_traffic, args=(sys.argv[1], int(sys.argv[2])), daemon=True).start()
    httpd = DualStackServer(("::", PORT), Handler)
    try:
        httpd.serve_forever()
    finally:
        httpd.server_close()
