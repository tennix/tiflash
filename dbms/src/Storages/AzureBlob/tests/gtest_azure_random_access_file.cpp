// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <Common/Exception.h>
#include <Common/Logger.h>
#include <Server/StorageConfigParser.h>
#include <Storages/AzureBlob/AzureClientFactory.h>
#include <Storages/AzureBlob/AzureRandomAccessFile.h>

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
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <utility>
#include <vector>

namespace DB::Azure::tests
{
namespace
{

struct RequestRecord
{
    String method;
    String path;
    String range_header;
    std::map<String, String> query;
};

class MockAzureState
{
public:
    void putBlob(String key, String data)
    {
        std::lock_guard lock(mutex);
        blobs[std::move(key)] = std::move(data);
    }

    void clear()
    {
        std::lock_guard lock(mutex);
        blobs.clear();
        requests.clear();
    }

    std::optional<String> getBlob(const String & key) const
    {
        std::lock_guard lock(mutex);
        auto it = blobs.find(key);
        if (it == blobs.end())
            return std::nullopt;
        return it->second;
    }

    void record(RequestRecord r)
    {
        std::lock_guard lock(mutex);
        requests.emplace_back(std::move(r));
    }

    std::vector<RequestRecord> getRequests() const
    {
        std::lock_guard lock(mutex);
        return requests;
    }

private:
    mutable std::mutex mutex;
    std::unordered_map<String, String> blobs;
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
        record.range_header = request.get("Range", "");
        for (const auto & [name, value] : uri.getQueryParameters())
            record.query[name] = value;
        state->record(std::move(record));

        String path = uri.getPath();
        if (!path.empty() && path.front() == '/')
            path.erase(0, 1);

        String blob_key;
        const auto slash = path.find('/');
        if (slash != String::npos)
            blob_key = path.substr(slash + 1);

        if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_HEAD)
        {
            auto blob = state->getBlob(blob_key);
            if (!blob.has_value())
            {
                response.setStatus(Poco::Net::HTTPResponse::HTTP_NOT_FOUND);
                response.send();
                return;
            }
            response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
            response.set("Content-Length", std::to_string(blob->size()));
            response.send();
            return;
        }

        if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_GET)
        {
            auto blob = state->getBlob(blob_key);
            if (!blob.has_value())
            {
                response.setStatus(Poco::Net::HTTPResponse::HTTP_NOT_FOUND);
                response.send();
                return;
            }

            const auto range = parseRangeHeader(request.get("Range", ""));
            String payload;
            if (!range.has_value())
            {
                payload = blob.value();
                response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
            }
            else
            {
                const auto [start, end] = range.value();
                if (start >= blob->size())
                    payload.clear();
                else
                {
                    const UInt64 bounded_end = std::min<UInt64>(end, blob->size() - 1);
                    payload = blob->substr(start, bounded_end - start + 1);
                }
                response.setStatus(Poco::Net::HTTPResponse::HTTP_PARTIAL_CONTENT);
            }
            response.set("Content-Length", std::to_string(payload.size()));
            auto & out = response.send();
            out << payload;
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

    String endpoint() const { return "http://127.0.0.1:" + std::to_string(socket.address().port()); }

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
    cfg.enable(false, Logger::get("gtest_azure_random_access_file"));
    return cfg;
}

std::optional<RequestRecord> lastGetRequest(const std::vector<RequestRecord> & requests)
{
    std::optional<RequestRecord> last;
    for (const auto & r : requests)
        if (r.method == Poco::Net::HTTPRequest::HTTP_GET)
            last = r;
    return last;
}

std::once_flag init_once;
std::unique_ptr<MockAzureServer> test_server;
std::shared_ptr<MockAzureState> test_state;

void ensureTestClientFactoryInited()
{
    std::call_once(init_once, []() {
        test_server = std::make_unique<MockAzureServer>();
        test_state = test_server->getState();

        auto cfg = makeConfig(*test_server);
        auto & factory = ClientFactory::instance();
        factory.init(cfg, true);
        factory.enable(false, Logger::get("gtest_azure_random_access_file"));
        [[maybe_unused]] auto client = factory.sharedClient();
    });
}

class AzureRandomAccessFileTest : public ::testing::Test
{
protected:
    void SetUp() override
    {
        ensureTestClientFactoryInited();
        ASSERT_TRUE(test_state != nullptr);
        test_state->clear();
        state = test_state;
    }

protected:
    inline static std::shared_ptr<MockAzureState> state;
};

}

TEST_F(AzureRandomAccessFileTest, RangeHeaderAndBytes)
{
    state->putBlob("root/blob.bin", "abcdefghij");

    auto file = AzureRandomAccessFile::create("/blob.bin");
    ASSERT_EQ(file->seek(2, SEEK_SET), 2);

    char buf[4] = {};
    ASSERT_EQ(file->read(buf, sizeof(buf)), 4);
    ASSERT_EQ(String(buf, sizeof(buf)), "cdef");

    const auto req = lastGetRequest(state->getRequests());
    ASSERT_TRUE(req.has_value());
    ASSERT_EQ(req->path, "/test-container/root/blob.bin");
    ASSERT_EQ(req->range_header, "bytes=2-5");
}

TEST_F(AzureRandomAccessFileTest, SeekThenReadReturnsExpectedBytes)
{
    state->putBlob("root/seek.bin", "abcdefghij");

    auto file = AzureRandomAccessFile::create("seek.bin");

    char buf0[3] = {};
    ASSERT_EQ(file->read(buf0, sizeof(buf0)), 3);
    ASSERT_EQ(String(buf0, sizeof(buf0)), "abc");

    ASSERT_EQ(file->seek(5, SEEK_SET), 5);
    char buf1[2] = {};
    ASSERT_EQ(file->read(buf1, sizeof(buf1)), 2);
    ASSERT_EQ(String(buf1, sizeof(buf1)), "fg");

    ASSERT_EQ(file->seek(1, SEEK_SET), 1);
    char buf2[2] = {};
    ASSERT_EQ(file->read(buf2, sizeof(buf2)), 2);
    ASSERT_EQ(String(buf2, sizeof(buf2)), "bc");

    const auto req = lastGetRequest(state->getRequests());
    ASSERT_TRUE(req.has_value());
    ASSERT_EQ(req->path, "/test-container/root/seek.bin");
    ASSERT_EQ(req->range_header, "bytes=1-2");
}

TEST_F(AzureRandomAccessFileTest, MissingBlobThrows)
{
    auto file = AzureRandomAccessFile::create("missing.bin");
    char buf[1] = {};
    EXPECT_THROW(
        {
            [[maybe_unused]] const auto n = file->read(buf, sizeof(buf));
        },
        DB::Exception);
}

}
