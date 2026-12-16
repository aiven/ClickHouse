#pragma once

#include "config.h"

#if USE_AZURE_BLOB_STORAGE

#include <base/types.h>

#include <Poco/URI.h>
#include <azure/storage/common/internal/shared_key_policy.hpp>

namespace DB
{

/// Shared Key policy that obtains the signature from a separate signing service instead of computing it
/// from the account key. The string to sign is built locally as usual, sent as `{"stringToSign": "..."}`,
/// and the service answers `{"signature": "<base64 of a 32-byte HMAC>"}`. Any failure throws, so the
/// request is not sent.
class AzureDelegatedKeyPolicy : public Azure::Storage::_internal::SharedKeyPolicy
{
public:
    AzureDelegatedKeyPolicy(const String & account_name, const Poco::URI & signature_delegation_url_);

    std::unique_ptr<HttpPolicy> Clone() const override;

protected:
    std::string GetSignature(const std::string & string_to_sign) const override;

private:
    const Poco::URI signature_delegation_url;
};

}

#endif
