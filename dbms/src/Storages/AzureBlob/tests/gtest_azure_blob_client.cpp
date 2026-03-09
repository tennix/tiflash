#include <Storages/AzureBlob/AzureBlobClient.h>
#include <gtest/gtest.h>

#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPRequestHandler.h>
#include <Poco/Net/HTTPRequestHandlerFactory.h>
#include <Poco/Net/HTTPServer.h>
#include <Poco/Net/HTTPServerParams.h>
#include <Poco/Net/HTTPServerRequest.h>
#include <Poco/Net/HTTPServerResponse.h>
#include <Poco/Net/ServerSocket.h>
#include <Poco/URI.h>

#include <algorithm>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <utility>
#include <vector>

namespace DB
{
namespace Azure
{
namespace tests
{
namespace
{
struct RequestRecord
{
    String method;
    String path;
    String body;
    String authorization;
    String range_header;
    String x_ms_date;
    String x_ms_version;
    String x_ms_client_request_id;
    std::map<String, String> query;
};

struct ListEntry
{
    String name;
    Int64 size = 0;
};

struct ListPage
{
    std::vector<ListEntry> entries;
    String next_marker;
};

class MockAzureState
{
public:
    void putBlob(String key, String data)
    {
        std::lock_guard lock(mutex);
        blobs[std::move(key)] = std::move(data);
    }

    std::optional<String> getBlob(const String & key) const
    {
        std::lock_guard lock(mutex);
        auto it = blobs.find(key);
        if (it == blobs.end())
            return std::nullopt;
        return it->second;
    }

    bool eraseBlob(const String & key)
    {
        std::lock_guard lock(mutex);
        return blobs.erase(key) > 0;
    }

    void putBlock(String key, String block_id, String data)
    {
        std::lock_guard lock(mutex);
        blocks[std::move(key)][std::move(block_id)] = std::move(data);
    }

    void commitBlocks(const String & key, const std::vector<String> & block_ids)
    {
        std::lock_guard lock(mutex);
        String merged;
        auto block_set_it = blocks.find(key);
        if (block_set_it != blocks.end())
        {
            for (const auto & block_id : block_ids)
            {
                auto block_it = block_set_it->second.find(block_id);
                if (block_it != block_set_it->second.end())
                    merged += block_it->second;
            }
        }
        blobs[key] = std::move(merged);
    }

    void setListPage(String marker, ListPage page)
    {
        std::lock_guard lock(mutex);
        list_pages[std::move(marker)] = std::move(page);
    }

    ListPage getListPage(const String & marker, const String & prefix) const
    {
        std::lock_guard lock(mutex);
        auto page_it = list_pages.find(marker);
        if (page_it != list_pages.end())
            return page_it->second;

        ListPage page;
        for (const auto & [key, value] : blobs)
        {
            if (startsWith(key, prefix))
                page.entries.push_back(ListEntry{key, static_cast<Int64>(value.size())});
        }
        std::sort(page.entries.begin(), page.entries.end(), [](const ListEntry & lhs, const ListEntry & rhs) {
            return lhs.name < rhs.name;
        });
        return page;
    }

    std::optional<String> getBlobRange(const String & key, const std::optional<std::pair<UInt64, UInt64>> & range) const
    {
        std::lock_guard lock(mutex);
        auto it = blobs.find(key);
        if (it == blobs.end())
            return std::nullopt;

        if (!range.has_value())
            return it->second;

        const auto [start, end] = range.value();
        if (start >= it->second.size())
            return String{};
        const UInt64 bounded_end = std::min<UInt64>(end, it->second.size() - 1);
        return it->second.substr(start, bounded_end - start + 1);
    }

    std::optional<Int64> getBlobSize(const String & key) const
    {
        std::lock_guard lock(mutex);
        auto it = blobs.find(key);
        if (it == blobs.end())
            return std::nullopt;
        return static_cast<Int64>(it->second.size());
    }

    void recordRequest(RequestRecord record)
    {
        std::lock_guard lock(mutex);
        requests.emplace_back(std::move(record));
    }

    std::vector<RequestRecord> getRequests() const
    {
        std::lock_guard lock(mutex);
        return requests;
    }

    std::optional<RequestRecord> lastRequest() const
    {
        std::lock_guard lock(mutex);
        if (requests.empty())
            return std::nullopt;
        return requests.back();
    }

    void failOnceWith503(String method, String key)
    {
        std::lock_guard lock(mutex);
        transient_503_remaining[std::move(method) + ":" + std::move(key)] = 1;
    }

    bool consume503(const String & method, const String & key)
    {
        std::lock_guard lock(mutex);
        String fail_key = method + ":" + key;
        auto it = transient_503_remaining.find(fail_key);
        if (it == transient_503_remaining.end() || it->second == 0)
            return false;
        --it->second;
        return true;
    }

private:
    mutable std::mutex mutex;
    std::unordered_map<String, String> blobs;
    std::unordered_map<String, std::unordered_map<String, String>> blocks;
    std::unordered_map<String, ListPage> list_pages;
    std::unordered_map<String, size_t> transient_503_remaining;
    std::vector<RequestRecord> requests;
};

std::optional<std::pair<UInt64, UInt64>> parseRangeHeader(const String & range)
{
    if (range.empty())
        return std::nullopt;

    constexpr std::string_view prefix = "bytes=";
    if (!range.starts_with(prefix))
        return std::nullopt;

    const String bound = range.substr(prefix.size());
    const auto pos = bound.find('-');
    if (pos == String::npos)
        return std::nullopt;

    const String left = bound.substr(0, pos);
    const String right = bound.substr(pos + 1);
    if (left.empty() || right.empty())
        return std::nullopt;

    return std::make_pair(static_cast<UInt64>(std::stoull(left)), static_cast<UInt64>(std::stoull(right)));
}

std::vector<String> parseBlockIdsFromBlockList(const String & payload)
{
    std::vector<String> block_ids;
    const String start_tag = "<Latest>";
    const String end_tag = "</Latest>";
    size_t pos = 0;
    while (true)
    {
        const auto begin = payload.find(start_tag, pos);
        if (begin == String::npos)
            break;
        const auto value_begin = begin + start_tag.size();
        const auto end = payload.find(end_tag, value_begin);
        if (end == String::npos)
            break;
        block_ids.push_back(payload.substr(value_begin, end - value_begin));
        pos = end + end_tag.size();
    }
    return block_ids;
}

class MockAzureHandler : public Poco::Net::HTTPRequestHandler
{
public:
    explicit MockAzureHandler(std::shared_ptr<MockAzureState> state_)
        : state(std::move(state_))
    {}

    void handleRequest(Poco::Net::HTTPServerRequest & request, Poco::Net::HTTPServerResponse & response) override
    {
        const Poco::URI uri(request.getURI());
        RequestRecord record;
        record.method = request.getMethod();
        record.path = uri.getPath();
        record.authorization = request.get("Authorization", "");
        record.range_header = request.get("Range", "");
        record.x_ms_date = request.get("x-ms-date", "");
        record.x_ms_version = request.get("x-ms-version", "");
        record.x_ms_client_request_id = request.get("x-ms-client-request-id", "");
        for (const auto & [name, value] : uri.getQueryParameters())
            record.query[name] = value;

        String body{std::istreambuf_iterator<char>(request.stream()), std::istreambuf_iterator<char>()};
        record.body = body;

        String path = uri.getPath();
        if (!path.empty() && path.front() == '/')
            path.erase(0, 1);

        String blob_key;
        const auto slash = path.find('/');
        if (slash != String::npos)
            blob_key = path.substr(slash + 1);

        state->recordRequest(record);

        if (record.query.contains("restype") && record.query.contains("comp") && record.query.at("restype") == "container"
            && record.query.at("comp") == "list")
        {
            const String marker = record.query.contains("marker") ? record.query.at("marker") : "";
            const String prefix = record.query.contains("prefix") ? record.query.at("prefix") : "";
            const auto page = state->getListPage(marker, prefix);

            String payload = "<?xml version=\"1.0\" encoding=\"utf-8\"?><EnumerationResults><Blobs>";
            for (const auto & entry : page.entries)
            {
                payload += "<Blob><Name>" + entry.name + "</Name><Properties><Content-Length>" + std::to_string(entry.size)
                    + "</Content-Length></Properties></Blob>";
            }
            payload += "</Blobs><NextMarker>" + page.next_marker + "</NextMarker></EnumerationResults>";

            response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
            response.setContentType("application/xml");
            auto & out = response.send();
            out << payload;
            return;
        }

        if (state->consume503(record.method, blob_key))
        {
            response.setStatus(Poco::Net::HTTPResponse::HTTP_SERVICE_UNAVAILABLE);
            response.set("x-ms-retry-after-ms", "1");
            auto & out = response.send();
            out << "transient";
            return;
        }

        if (record.method == Poco::Net::HTTPRequest::HTTP_HEAD)
        {
            auto size = state->getBlobSize(blob_key);
            if (!size.has_value())
            {
                response.setStatus(Poco::Net::HTTPResponse::HTTP_NOT_FOUND);
                response.send();
                return;
            }
            response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
            response.set("Content-Length", std::to_string(size.value()));
            response.send();
            return;
        }

        if (record.method == Poco::Net::HTTPRequest::HTTP_GET)
        {
            const auto range = parseRangeHeader(record.range_header);
            auto content = state->getBlobRange(blob_key, range);
            if (!content.has_value())
            {
                response.setStatus(Poco::Net::HTTPResponse::HTTP_NOT_FOUND);
                response.send();
                return;
            }

            response.setStatus(range.has_value() ? Poco::Net::HTTPResponse::HTTP_PARTIAL_CONTENT
                                                 : Poco::Net::HTTPResponse::HTTP_OK);
            response.set("Content-Length", std::to_string(content->size()));
            auto & out = response.send();
            out << content.value();
            return;
        }

        if (record.method == Poco::Net::HTTPRequest::HTTP_PUT)
        {
            if (record.query.contains("comp") && record.query.at("comp") == "block")
            {
                if (record.query.contains("blockid"))
                    state->putBlock(blob_key, record.query.at("blockid"), body);
                response.setStatus(Poco::Net::HTTPResponse::HTTP_CREATED);
                response.send();
                return;
            }

            if (record.query.contains("comp") && record.query.at("comp") == "blocklist")
            {
                const auto block_ids = parseBlockIdsFromBlockList(body);
                state->commitBlocks(blob_key, block_ids);
                response.setStatus(Poco::Net::HTTPResponse::HTTP_CREATED);
                response.send();
                return;
            }

            state->putBlob(blob_key, body);
            response.setStatus(Poco::Net::HTTPResponse::HTTP_CREATED);
            response.send();
            return;
        }

        if (record.method == Poco::Net::HTTPRequest::HTTP_DELETE)
        {
            if (!state->eraseBlob(blob_key))
                response.setStatus(Poco::Net::HTTPResponse::HTTP_NOT_FOUND);
            else
                response.setStatus(Poco::Net::HTTPResponse::HTTP_ACCEPTED);
            response.send();
            return;
        }

        response.setStatus(Poco::Net::HTTPResponse::HTTP_BAD_REQUEST);
        response.send();
    }

private:
    std::shared_ptr<MockAzureState> state;
};

class MockAzureHandlerFactory : public Poco::Net::HTTPRequestHandlerFactory
{
public:
    explicit MockAzureHandlerFactory(std::shared_ptr<MockAzureState> state_)
        : state(std::move(state_))
    {}

    Poco::Net::HTTPRequestHandler * createRequestHandler(const Poco::Net::HTTPServerRequest &) override
    {
        return new MockAzureHandler(state);
    }

private:
    std::shared_ptr<MockAzureState> state;
};

class MockAzureServer
{
public:
    MockAzureServer()
        : state(std::make_shared<MockAzureState>())
        , socket(0)
    {
        Poco::Net::HTTPServerParams::Ptr params = new Poco::Net::HTTPServerParams;
        params->setMaxQueued(16);
        params->setMaxThreads(16);
        server = std::make_shared<Poco::Net::HTTPServer>(new MockAzureHandlerFactory(state), socket, params);
        server->start();
    }

    ~MockAzureServer()
    {
        if (server)
            server->stopAll();
    }

    String endpoint() const
    {
        return "http://127.0.0.1:" + std::to_string(socket.address().port());
    }

    std::shared_ptr<MockAzureState> getState() const { return state; }

private:
    std::shared_ptr<MockAzureState> state;
    Poco::Net::ServerSocket socket;
    std::shared_ptr<Poco::Net::HTTPServer> server;
};

StorageAzureBlobConfig makeConfig(const MockAzureServer & server)
{
    StorageAzureBlobConfig cfg;
    cfg.endpoint = server.endpoint();
    cfg.container = "test-container";
    cfg.root = "root/";
    cfg.auth = "sas";
    cfg.sas_token = "sv=2025-01-05&sig=unit-test";
    cfg.azure_api_version = "2025-01-05";
    cfg.connection_timeout_ms = 5000;
    cfg.request_timeout_ms = 5000;
    cfg.max_connections = 8;
    return cfg;
}

size_t countListRequests(const std::vector<RequestRecord> & requests)
{
    size_t count = 0;
    for (const auto & request : requests)
    {
        if (request.method == Poco::Net::HTTPRequest::HTTP_GET && request.query.contains("comp")
            && request.query.at("comp") == "list")
            ++count;
    }
    return count;
}

}

TEST(AzureBlobClientTest, RangeHeaderAndBytes)
{
    MockAzureServer server;
    auto state = server.getState();
    state->putBlob("root/blob.bin", "abcdefghij");

    AzureBlobClient client(makeConfig(server), true);
    ASSERT_EQ(client.getRange("/blob.bin", 2, 4), "cdef");

    auto request = state->lastRequest();
    ASSERT_TRUE(request.has_value());
    ASSERT_EQ(request->method, Poco::Net::HTTPRequest::HTTP_GET);
    ASSERT_EQ(request->path, "/test-container/root/blob.bin");
    ASSERT_EQ(request->range_header, "bytes=2-5");
    ASSERT_TRUE(request->authorization.empty());
    ASSERT_FALSE(request->x_ms_date.empty());
    ASSERT_EQ(request->x_ms_version, "2025-01-05");
    ASSERT_FALSE(request->x_ms_client_request_id.empty());
}

TEST(AzureBlobClientTest, ListPaginationConsumesNextMarker)
{
    MockAzureServer server;
    auto state = server.getState();

    state->setListPage("", ListPage{{ListEntry{"root/p1", 11}}, "marker-1"});
    state->setListPage("marker-1", ListPage{{ListEntry{"root/p2", 22}}, ""});

    AzureBlobClient client(makeConfig(server), true);
    const auto blobs = client.listPrefix("");

    ASSERT_EQ(blobs.size(), 2);
    ASSERT_EQ(blobs[0].key, "p1");
    ASSERT_EQ(blobs[0].size, 11);
    ASSERT_EQ(blobs[1].key, "p2");
    ASSERT_EQ(blobs[1].size, 22);

    const auto requests = state->getRequests();
    ASSERT_EQ(countListRequests(requests), 2);
    ASSERT_EQ(requests[0].query.at("prefix"), "root/");
    ASSERT_EQ(requests[1].query.at("marker"), "marker-1");
}

TEST(AzureBlobClientTest, PutSmallBlobStoresContent)
{
    MockAzureServer server;
    auto state = server.getState();

    AzureBlobClient client(makeConfig(server), true);
    client.putSmallBlob("/small.txt", "hello-azure");

    auto stored = state->getBlob("root/small.txt");
    ASSERT_TRUE(stored.has_value());
    ASSERT_EQ(stored.value(), "hello-azure");
}

TEST(AzureBlobClientTest, RetryOn503ThenSuccess)
{
    MockAzureServer server;
    auto state = server.getState();
    state->putBlob("root/retry.bin", "0123456789");
    state->failOnceWith503(Poco::Net::HTTPRequest::HTTP_GET, "root/retry.bin");

    AzureBlobClient client(makeConfig(server), true);
    ASSERT_EQ(client.getRange("retry.bin", 0, 5), "01234");

    size_t get_requests = 0;
    for (const auto & request : state->getRequests())
    {
        if (request.method == Poco::Net::HTTPRequest::HTTP_GET && request.path == "/test-container/root/retry.bin")
            ++get_requests;
    }
    ASSERT_EQ(get_requests, 2);
}

TEST(AzureBlobClientTest, HeadPutEmptyAndDelete)
{
    MockAzureServer server;
    AzureBlobClient client(makeConfig(server), true);

    client.putEmpty("empty.bin");
    const auto head_after_put = client.head("empty.bin");
    ASSERT_TRUE(head_after_put.exists);
    ASSERT_EQ(head_after_put.size, 0);

    client.remove("empty.bin");
    const auto head_after_delete = client.head("empty.bin");
    ASSERT_FALSE(head_after_delete.exists);
}

}
}
}
