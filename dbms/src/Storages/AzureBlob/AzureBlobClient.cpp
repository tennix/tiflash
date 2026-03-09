#include <Storages/AzureBlob/AzureBlobClient.h>

#include <Common/Exception.h>
#include <Common/StringUtils/StringUtils.h>
#include <IO/HTTPCommon.h>
#include <Poco/DateTime.h>
#include <Poco/DateTimeFormat.h>
#include <Poco/DateTimeFormatter.h>
#include <Poco/DateTimeParser.h>
#include <Poco/Exception.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/Net/NetException.h>
#include <Poco/String.h>
#include <Poco/Timestamp.h>
#include <Poco/URI.h>
#include <Poco/UUIDGenerator.h>
#include <aws/core/utils/xml/XmlSerializer.h>

#include <chrono>
#include <iterator>
#include <limits>
#include <random>
#include <thread>

namespace DB::ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int CANNOT_PARSE_TEXT;
extern const int LOGICAL_ERROR;
extern const int NETWORK_ERROR;
extern const int RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
}

namespace DB
{
namespace Azure
{
namespace
{
String normalizeRoot(String root)
{
    Poco::trimInPlace(root);
    if (root.empty())
        return "/";
    if (root.front() == '/' && root.size() > 1)
        root.erase(0, 1);
    if (!root.ends_with('/'))
        root += '/';
    return root;
}

bool isSuccessfulStatus(Int32 status)
{
    return status >= 200 && status <= 299;
}

bool isTransientStatus(Int32 status)
{
    return status == 408 || status == 429 || status == 500 || status == 503 || status == 504;
}
}

AzureBlobClient::AzureBlobClient(
    const StorageAzureBlobConfig & config_,
    bool mock_,
    std::shared_ptr<ManagedIdentityTokenProvider> token_provider_)
    : config(config_)
    , mock(mock_)
    , key_root(normalizeRoot(config.root))
    , timeouts(ConnectionTimeouts(
          Poco::Timespan(config.connection_timeout_ms * 1000),
          Poco::Timespan(config.request_timeout_ms * 1000),
          Poco::Timespan(config.request_timeout_ms * 1000)))
{
    Poco::trimInPlace(config.auth);
    Poco::toLowerInPlace(config.auth);
    Poco::trimInPlace(config.sas_token);
    if (!config.sas_token.empty() && config.sas_token.front() == '?')
        config.sas_token.erase(0, 1);

    Poco::URI endpoint_uri(config.endpoint);
    endpoint_path = endpoint_uri.getPath();
    if (endpoint_path.empty())
        endpoint_path = "/";
    if (endpoint_path.front() != '/')
        endpoint_path.insert(endpoint_path.begin(), '/');
    while (endpoint_path.size() > 1 && endpoint_path.back() == '/')
        endpoint_path.pop_back();

    use_managed_identity_auth = config.auth != "sas";
    if (use_managed_identity_auth)
    {
        token_provider = std::move(token_provider_);
        if (!token_provider)
            token_provider = std::make_shared<ManagedIdentityTokenProvider>();
    }
}

String AzureBlobClient::normalizedKey(std::string_view key) const
{
    String normalized{key};
    if (!normalized.empty() && normalized.front() == '/')
        normalized.erase(0, 1);
    return normalized;
}

String AzureBlobClient::keyWithRoot(std::string_view key) const
{
    String normalized = normalizedKey(key);
    if (key_root == "/")
        return normalized;
    return key_root + normalized;
}

String AzureBlobClient::keyWithoutRoot(std::string_view key_with_root) const
{
    String normalized = normalizedKey(key_with_root);
    if (key_root == "/")
        return normalized;
    if (startsWith(normalized, key_root))
        return normalized.substr(key_root.size());
    return normalized;
}

String AzureBlobClient::currentRFC1123Time() const
{
    return Poco::DateTimeFormatter::format(Poco::Timestamp(), Poco::DateTimeFormat::RFC1123_FORMAT);
}

UInt64 AzureBlobClient::computeBackoffMs(size_t transient_attempt) const
{
    const size_t capped_shift = std::min<size_t>(transient_attempt - 1, 7);
    const UInt64 base_ms = std::min<UInt64>(100ULL << capped_shift, 5000ULL);
    thread_local std::mt19937 rng{std::random_device{}()};
    std::uniform_int_distribution<UInt64> dist(0, 100);
    return base_ms + dist(rng);
}

std::optional<UInt64> AzureBlobClient::parseRetryAfterMs(const HttpResponseData & response) const
{
    if (const auto it = response.headers.find("x-ms-retry-after-ms"); it != response.headers.end())
    {
        try
        {
            size_t parsed = 0;
            const UInt64 delay_ms = std::stoull(it->second, &parsed);
            if (parsed == it->second.size())
                return delay_ms;
        }
        catch (...)
        {
        }
    }

    if (const auto it = response.headers.find("retry-after"); it != response.headers.end())
    {
        String retry_after = it->second;
        Poco::trimInPlace(retry_after);
        if (retry_after.empty())
            return std::nullopt;

        try
        {
            size_t parsed = 0;
            const UInt64 delay_seconds = std::stoull(retry_after, &parsed);
            if (parsed == retry_after.size())
                return delay_seconds * 1000;
        }
        catch (...)
        {
        }

        Poco::DateTime date_time;
        int timezone_differential = 0;
        if (Poco::DateTimeParser::tryParse(retry_after, date_time, timezone_differential))
        {
            date_time.makeUTC(timezone_differential);
            Poco::Timestamp now;
            auto diff_us = date_time.timestamp() - now;
            if (diff_us > 0)
                return static_cast<UInt64>(diff_us / 1000);
            return 0;
        }
    }

    return std::nullopt;
}

AzureBlobClient::HttpResponseData AzureBlobClient::performRequestOnce(
    const RequestOptions & options,
    const std::optional<String> & bearer_token) const
{
    Poco::URI uri(config.endpoint);

    String path = endpoint_path;
    if (!path.ends_with('/'))
        path += '/';
    path += config.container;
    if (!options.blob_key.empty())
    {
        path += '/';
        path += keyWithRoot(options.blob_key);
    }
    uri.setPath(path);

    uri.setRawQuery("");
    for (const auto & [name, value] : options.query_parameters)
        uri.addQueryParameter(name, value);

    if (!use_managed_identity_auth && !config.sas_token.empty())
    {
        String raw_query = uri.getRawQuery();
        if (!raw_query.empty())
            raw_query += '&';
        raw_query += config.sas_token;
        uri.setRawQuery(raw_query);
    }

    auto session = makeHTTPSession(uri, timeouts, true);
    String request_uri = uri.getPathEtc();
    if (request_uri.empty())
        request_uri = "/";

    Poco::Net::HTTPRequest request(options.method, request_uri, Poco::Net::HTTPRequest::HTTP_1_1);
    request.set("x-ms-date", currentRFC1123Time());
    request.set("x-ms-version", config.azure_api_version);
    request.set("x-ms-client-request-id", Poco::UUIDGenerator::defaultGenerator().createRandom().toString());

    if (use_managed_identity_auth)
    {
        if (!bearer_token.has_value())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Managed identity token is not available");
        request.set("Authorization", "Bearer " + bearer_token.value());
    }

    for (const auto & [name, value] : options.headers)
        request.set(name, value);

    if (options.has_body)
        request.setContentLength64(static_cast<Poco::UInt64>(options.body.size()));

    auto & out = session->sendRequest(request);
    if (options.has_body && !options.body.empty())
        out.write(options.body.data(), static_cast<std::streamsize>(options.body.size()));

    Poco::Net::HTTPResponse response;
    auto & in = session->receiveResponse(response);

    HttpResponseData data;
    data.status = static_cast<Int32>(response.getStatus());
    data.reason = response.getReason();
    data.body.assign(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
    for (const auto & [name, value] : response)
    {
        String normalized_name = name;
        Poco::toLowerInPlace(normalized_name);
        data.headers[std::move(normalized_name)] = value;
    }
    return data;
}

AzureBlobClient::HttpResponseData AzureBlobClient::performRequest(const RequestOptions & options) const
{
    constexpr size_t max_transient_attempts = 5;
    size_t transient_attempts = 0;
    bool retried_after_401 = false;

    while (true)
    {
        try
        {
            std::optional<String> token;
            if (use_managed_identity_auth)
                token = token_provider->getToken();

            auto response = performRequestOnce(options, token);
            if (response.status == 401 && use_managed_identity_auth && !retried_after_401)
            {
                token_provider->forceRefreshToken();
                retried_after_401 = true;
                continue;
            }

            if (isTransientStatus(response.status))
            {
                ++transient_attempts;
                if (transient_attempts >= max_transient_attempts)
                    return response;
                const UInt64 delay_ms = parseRetryAfterMs(response).value_or(computeBackoffMs(transient_attempts));
                std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
                continue;
            }

            return response;
        }
        catch (const Poco::TimeoutException & e)
        {
            ++transient_attempts;
            if (transient_attempts >= max_transient_attempts)
            {
                throw Exception(
                    ErrorCodes::NETWORK_ERROR,
                    "Azure request timeout after retries, method={} key={} error={}",
                    options.method,
                    options.blob_key,
                    e.displayText());
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(computeBackoffMs(transient_attempts)));
        }
        catch (const Poco::Net::NetException & e)
        {
            ++transient_attempts;
            if (transient_attempts >= max_transient_attempts)
            {
                throw Exception(
                    ErrorCodes::NETWORK_ERROR,
                    "Azure network request failed after retries, method={} key={} error={}",
                    options.method,
                    options.blob_key,
                    e.displayText());
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(computeBackoffMs(transient_attempts)));
        }
    }
}

void AzureBlobClient::ensureSuccess(const RequestOptions & options, const HttpResponseData & response) const
{
    if (isSuccessfulStatus(response.status))
        return;

    throw Exception(
        ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER,
        "Azure request failed, method={} key={} status={} reason={} body='{}'",
        options.method,
        options.blob_key,
        response.status,
        response.reason,
        response.body);
}

BlobHeadResult AzureBlobClient::head(std::string_view key) const
{
    RequestOptions options;
    options.method = Poco::Net::HTTPRequest::HTTP_HEAD;
    options.blob_key = normalizedKey(key);

    auto response = performRequest(options);
    if (response.status == 404)
        return BlobHeadResult{};
    ensureSuccess(options, response);

    BlobHeadResult result;
    result.exists = true;
    if (const auto it = response.headers.find("content-length"); it != response.headers.end() && !it->second.empty())
    {
        try
        {
            result.size = std::stoll(it->second);
        }
        catch (const std::exception & e)
        {
            throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Invalid Content-Length header '{}': {}", it->second, e.what());
        }
    }
    if (const auto it = response.headers.find("last-modified"); it != response.headers.end() && !it->second.empty())
    {
        int tzd = 0;
        Poco::DateTime dt;
        if (Poco::DateTimeParser::tryParse(Poco::DateTimeFormat::HTTP_FORMAT, it->second, dt, tzd))
            result.mtime = std::chrono::system_clock::time_point{std::chrono::microseconds{dt.timestamp().epochMicroseconds()}};
    }
    return result;
}

String AzureBlobClient::getRange(std::string_view key, UInt64 offset, UInt64 size) const
{
    if (size == 0)
        return {};

    if (offset > std::numeric_limits<UInt64>::max() - (size - 1))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid range offset={} size={}", offset, size);

    RequestOptions options;
    options.method = Poco::Net::HTTPRequest::HTTP_GET;
    options.blob_key = normalizedKey(key);
    options.headers.emplace_back("Range", fmt::format("bytes={}-{}", offset, offset + size - 1));

    auto response = performRequest(options);
    ensureSuccess(options, response);
    return response.body;
}

void AzureBlobClient::putEmpty(std::string_view key) const
{
    RequestOptions options;
    options.method = Poco::Net::HTTPRequest::HTTP_PUT;
    options.blob_key = normalizedKey(key);
    options.headers.emplace_back("x-ms-blob-type", "BlockBlob");
    options.has_body = true;

    auto response = performRequest(options);
    ensureSuccess(options, response);
}

void AzureBlobClient::putSmallBlob(std::string_view key, std::string_view data) const
{
    RequestOptions options;
    options.method = Poco::Net::HTTPRequest::HTTP_PUT;
    options.blob_key = normalizedKey(key);
    options.headers.emplace_back("x-ms-blob-type", "BlockBlob");
    options.body = String(data);
    options.has_body = true;

    auto response = performRequest(options);
    ensureSuccess(options, response);
}

void AzureBlobClient::putBlock(std::string_view key, std::string_view block_id_base64, std::string_view data) const
{
    RequestOptions options;
    options.method = Poco::Net::HTTPRequest::HTTP_PUT;
    options.blob_key = normalizedKey(key);
    options.query_parameters.emplace_back("comp", "block");
    options.query_parameters.emplace_back("blockid", String(block_id_base64));
    options.body = String(data);
    options.has_body = true;

    auto response = performRequest(options);
    ensureSuccess(options, response);
}

String AzureBlobClient::buildPutBlockListBody(const Strings & block_ids_base64) const
{
    String body;
    body.reserve(64 + block_ids_base64.size() * 64);
    body += "<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList>";
    for (const auto & block_id : block_ids_base64)
    {
        body += "<Latest>";
        body += block_id;
        body += "</Latest>";
    }
    body += "</BlockList>";
    return body;
}

void AzureBlobClient::putBlockList(std::string_view key, const Strings & block_ids_base64) const
{
    RequestOptions options;
    options.method = Poco::Net::HTTPRequest::HTTP_PUT;
    options.blob_key = normalizedKey(key);
    options.query_parameters.emplace_back("comp", "blocklist");
    options.headers.emplace_back("Content-Type", "application/xml");
    options.body = buildPutBlockListBody(block_ids_base64);
    options.has_body = true;

    auto response = performRequest(options);
    ensureSuccess(options, response);
}

void AzureBlobClient::remove(std::string_view key) const
{
    RequestOptions options;
    options.method = Poco::Net::HTTPRequest::HTTP_DELETE;
    options.blob_key = normalizedKey(key);

    auto response = performRequest(options);
    if (response.status == 404)
        return;
    ensureSuccess(options, response);
}

std::vector<BlobInfo> AzureBlobClient::parseListBlobsBody(const String & body, String & next_marker) const
{
    std::vector<BlobInfo> blobs;

    auto document = Aws::Utils::Xml::XmlDocument::CreateFromXmlString(body);
    if (!document.WasParseSuccessful())
        throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Failed to parse Azure list response XML: {}", document.GetErrorMessage());

    auto root = document.GetRootElement();
    if (root.IsNull())
        throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Azure list response XML has no root element");

    auto blobs_node = root.FirstChild("Blobs");
    if (!blobs_node.IsNull())
    {
        for (auto blob_node = blobs_node.FirstChild("Blob"); !blob_node.IsNull(); blob_node = blob_node.NextNode("Blob"))
        {
            BlobInfo info;
            auto name_node = blob_node.FirstChild("Name");
            if (!name_node.IsNull())
                info.key = keyWithoutRoot(name_node.GetText());

            auto properties_node = blob_node.FirstChild("Properties");
            if (!properties_node.IsNull())
            {
                auto content_length_node = properties_node.FirstChild("Content-Length");
                if (!content_length_node.IsNull())
                {
                    const String content_length = content_length_node.GetText();
                    if (!content_length.empty())
                    {
                        try
                        {
                            info.size = std::stoll(content_length);
                        }
                        catch (const std::exception & e)
                        {
                            throw Exception(
                                ErrorCodes::CANNOT_PARSE_TEXT,
                                "Failed to parse Content-Length '{}' in Azure list response: {}",
                                content_length,
                                e.what());
                        }
                    }
                }
            }

            blobs.emplace_back(std::move(info));
        }
    }

    next_marker.clear();
    auto next_marker_node = root.FirstChild("NextMarker");
    if (!next_marker_node.IsNull())
        next_marker = next_marker_node.GetText();

    return blobs;
}

std::vector<BlobInfo> AzureBlobClient::listPrefix(std::string_view prefix) const
{
    std::vector<BlobInfo> blobs;
    String marker;
    String normalized_prefix = normalizedKey(prefix);
    String list_prefix = keyWithRoot(normalized_prefix);

    while (true)
    {
        RequestOptions options;
        options.method = Poco::Net::HTTPRequest::HTTP_GET;
        options.query_parameters.emplace_back("restype", "container");
        options.query_parameters.emplace_back("comp", "list");
        options.query_parameters.emplace_back("prefix", list_prefix);
        if (!marker.empty())
            options.query_parameters.emplace_back("marker", marker);

        auto response = performRequest(options);
        ensureSuccess(options, response);

        String next_marker;
        auto page = parseListBlobsBody(response.body, next_marker);
        blobs.insert(blobs.end(), page.begin(), page.end());

        if (next_marker.empty())
            break;
        marker = std::move(next_marker);
    }

    return blobs;
}

}
}
