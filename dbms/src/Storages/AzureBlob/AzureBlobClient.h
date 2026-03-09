#pragma once

#include <Core/Types.h>
#include <IO/ConnectionTimeouts.h>
#include <Server/StorageConfigParser.h>
#include <Storages/AzureBlob/ManagedIdentityTokenProvider.h>

#include <memory>
#include <optional>
#include <string_view>
#include <chrono>
#include <unordered_map>
#include <utility>
#include <vector>

namespace DB
{
namespace Azure
{

struct BlobHeadResult
{
    bool exists = false;
    Int64 size = 0;
    std::chrono::system_clock::time_point mtime;
};

struct BlobInfo
{
    String key;
    Int64 size = 0;
};

class AzureBlobClient
{
public:
    explicit AzureBlobClient(
        const StorageAzureBlobConfig & config_,
        bool mock_ = false,
        std::shared_ptr<ManagedIdentityTokenProvider> token_provider_ = nullptr);

    BlobHeadResult head(std::string_view key) const;
    String getRange(std::string_view key, UInt64 offset, UInt64 size) const;
    void putEmpty(std::string_view key) const;
    void putSmallBlob(std::string_view key, std::string_view data) const;
    void putBlock(std::string_view key, std::string_view block_id_base64, std::string_view data) const;
    void putBlockList(std::string_view key, const Strings & block_ids_base64) const;
    void remove(std::string_view key) const;
    std::vector<BlobInfo> listPrefix(std::string_view prefix) const;

    const StorageAzureBlobConfig & getConfig() const { return config; }
    bool isMock() const { return mock; }

private:
    struct RequestOptions
    {
        String method;
        String blob_key;
        std::vector<std::pair<String, String>> query_parameters;
        std::vector<std::pair<String, String>> headers;
        String body;
        bool has_body = false;
    };

    struct HttpResponseData
    {
        Int32 status = 0;
        String reason;
        String body;
        std::unordered_map<String, String> headers;
    };

    String normalizedKey(std::string_view key) const;
    String keyWithRoot(std::string_view key) const;
    String keyWithoutRoot(std::string_view key_with_root) const;
    String currentRFC1123Time() const;

    HttpResponseData performRequest(const RequestOptions & options) const;
    HttpResponseData performRequestOnce(const RequestOptions & options, const std::optional<String> & bearer_token) const;
    void ensureSuccess(const RequestOptions & options, const HttpResponseData & response) const;

    std::optional<UInt64> parseRetryAfterMs(const HttpResponseData & response) const;
    UInt64 computeBackoffMs(size_t transient_attempt) const;

    std::vector<BlobInfo> parseListBlobsBody(const String & body, String & next_marker) const;
    String buildPutBlockListBody(const Strings & block_ids_base64) const;

private:
    StorageAzureBlobConfig config;
    bool mock = false;
    String endpoint_path;
    String key_root;
    ConnectionTimeouts timeouts;
    bool use_managed_identity_auth = false;
    std::shared_ptr<ManagedIdentityTokenProvider> token_provider;
};

}
}
