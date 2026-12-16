#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureDelegatedKeyPolicy.h>

#if USE_AZURE_BLOB_STORAGE

#include <Common/Exception.h>
#include <Formats/FormatSettings.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/HTTPCommon.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/StreamCopier.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
}

namespace
{

bool isBase64Char(char c)
{
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '+' || c == '/';
}

/// The base64 encoding of an HMAC-SHA256: 43 characters and one padding character.
bool isSignature(const String & value)
{
    return value.size() == 44 && value.back() == '=' && std::all_of(value.begin(), value.end() - 1, isBase64Char);
}

}

AzureDelegatedKeyPolicy::AzureDelegatedKeyPolicy(const String & account_name, const Poco::URI & signature_delegation_url_)
    : SharedKeyPolicy(std::make_shared<Azure::Storage::StorageSharedKeyCredential>(account_name, /* accountKey = */ ""))
    , signature_delegation_url(signature_delegation_url_)
{
}

std::unique_ptr<Azure::Core::Http::Policies::HttpPolicy> AzureDelegatedKeyPolicy::Clone() const
{
    return std::make_unique<AzureDelegatedKeyPolicy>(m_credential->AccountName, signature_delegation_url);
}

std::string AzureDelegatedKeyPolicy::GetSignature(const std::string & string_to_sign) const
{
    WriteBufferFromOwnString body;
    writeCString("{\"stringToSign\":", body);
    writeJSONString(string_to_sign, body, FormatSettings{});
    writeChar('}', body);
    const String & body_str = body.str();

    Poco::Net::HTTPRequest request(
        Poco::Net::HTTPRequest::HTTP_POST, signature_delegation_url.getPathAndQuery(), Poco::Net::HTTPRequest::HTTP_1_1);
    if (signature_delegation_url.getPort())
        request.setHost(signature_delegation_url.getHost(), signature_delegation_url.getPort());
    else
        request.setHost(signature_delegation_url.getHost());
    request.setContentType("application/json");
    request.setContentLength(body_str.size());

    /// The service may close an idle connection at any time, so a connection is never reused.
    auto timeouts = ConnectionTimeouts()
        .withConnectionTimeout(30)
        .withSendTimeout(30)
        .withReceiveTimeout(30)
        .withHTTPKeepAliveTimeout(0);

    auto session = makeHTTPSession(HTTPConnectionGroupType::DISK, signature_delegation_url, timeouts);
    session->sendRequest(request) << body_str;

    Poco::Net::HTTPResponse response;
    auto & response_stream = session->receiveResponse(response);
    assertResponseIsOk(signature_delegation_url.toString(), response, response_stream, /* allow_redirects = */ false);

    String response_body;
    Poco::StreamCopier::copyToString(response_stream, response_body);

    Poco::JSON::Parser parser;
    auto signature = parser.parse(response_body).extract<Poco::JSON::Object::Ptr>()->getValue<String>("signature");
    if (!isSignature(signature))
        throw Exception(
            ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER,
            "The signing service at {} returned a value that is not a Shared Key signature",
            signature_delegation_url.toString());

    return signature;
}

}

#endif
