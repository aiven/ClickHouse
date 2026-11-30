#include <IO/S3/AWSAuthV4DelegatedSigner.h>

#if USE_AWS_S3

#include <Common/Exception.h>
#include <Common/logger_useful.h>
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

namespace S3
{

namespace
{

bool isSignature(const String & value)
{
    return value.size() == 64 && std::ranges::all_of(value, [](char c) { return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'); });
}

}

AWSAuthV4DelegatedSigner::AWSAuthV4DelegatedSigner(
    const String & signature_delegation_url_,
    const std::shared_ptr<Aws::Auth::AWSCredentialsProvider> & credentials_provider,
    const String & region,
    PayloadSigningPolicy signing_policy)
    : Aws::Client::AWSAuthV4Signer(credentials_provider, "s3", region, signing_policy, /* urlEscapePath = */ false)
    , signature_delegation_url(signature_delegation_url_)
    , log(getLogger("AWSAuthV4DelegatedSigner"))
{
}

Aws::String AWSAuthV4DelegatedSigner::GenerateSignature(
    const Aws::String & canonical_request,
    const Aws::String & /* date_value */,
    const Aws::String & /* simple_date */,
    const Aws::String & /* region */,
    const Aws::String & /* service_name */,
    const Aws::Auth::AWSCredentials & /* credentials */) const
{
    /// The SDK signs inside its own request loop, so failures are reported as an empty signature
    /// rather than an exception thrown through it.
    try
    {
        return requestSignature(canonical_request);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Signature delegation failed, the request is not sent");
        return {};
    }
}

String AWSAuthV4DelegatedSigner::requestSignature(const String & canonical_request) const
{
    WriteBufferFromOwnString body;
    writeCString("{\"canonicalRequest\":", body);
    writeJSONString(canonical_request, body, FormatSettings{});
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
            "The signing service at {} returned a value that is not a SigV4 signature",
            signature_delegation_url.toString());

    return signature;
}

}

}

#endif
