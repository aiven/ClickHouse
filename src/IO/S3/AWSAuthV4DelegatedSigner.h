#pragma once

#include "config.h"

#if USE_AWS_S3

#include <base/types.h>
#include <Common/Logger.h>

#include <Poco/URI.h>
#include <aws/core/auth/signer/AWSAuthV4Signer.h>

namespace DB::S3
{

/// SigV4 signer that obtains the signature from a separate signing service instead of computing it from
/// the secret key. The canonical request is built locally as usual, sent as `{"canonicalRequest": "..."}`,
/// and the service answers `{"signature": "<64 lowercase hex characters>"}`. Any failure yields an empty
/// signature, which fails the signing, so the request is not sent.
class AWSAuthV4DelegatedSigner : public Aws::Client::AWSAuthV4Signer
{
public:
    AWSAuthV4DelegatedSigner(
        const String & signature_delegation_url_,
        const std::shared_ptr<Aws::Auth::AWSCredentialsProvider> & credentials_provider,
        const String & region,
        PayloadSigningPolicy signing_policy);

protected:
    Aws::String GenerateSignature(
        const Aws::String & canonical_request,
        const Aws::String & date_value,
        const Aws::String & simple_date,
        const Aws::String & region,
        const Aws::String & service_name,
        const Aws::Auth::AWSCredentials & credentials) const override;

private:
    String requestSignature(const String & canonical_request) const;

    const Poco::URI signature_delegation_url;
    const LoggerPtr log;
};

}

#endif
