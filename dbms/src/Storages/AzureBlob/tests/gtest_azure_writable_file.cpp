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

#include <Server/StorageConfigParser.h>
#include <Storages/AzureBlob/AzureBlobClient.h>
#include <Storages/AzureBlob/AzureWritableFile.h>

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

#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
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
    String body;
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

    void putBlock(String key, String block_id, String data)
    {
        std::lock_guard lock(mutex);
        blocks[std::move(key)][std::move(block_id)] = std::move(data);
    }

    void commitBlocks(const String & key, const std::vector<String> & block_ids)
    {
        std::lock_guard lock(mutex);
        String merged;
        if (const auto block_set_it = blocks.find(key); block_set_it != blocks.end())
        {
            for (const auto & block_id : block_ids)
            {
                if (const auto it = block_set_it->second.find(block_id); it != block_set_it->second.end())
                    merged += it->second;
            }
        }
        blobs[key] = std::move(merged);
    }

    std::optional<String> getBlob(const String & key) const
    {
        std::lock_guard lock(mutex);
        if (const auto it = blobs.find(key); it != blobs.end())
            return it->second;
        return std::nullopt;
    }

    void record(RequestRecord record)
    {
        std::lock_guard lock(mutex);
        requests.emplace_back(std::move(record));
    }

    std::vector<RequestRecord> getRequests() const
    {
        std::lock_guard lock(mutex);
        return requests;
    }

private:
    mutable std::mutex mutex;
    std::unordered_map<String, String> blobs;
    std::unordered_map<String, std::unordered_map<String, String>> blocks;
    std::vector<RequestRecord> requests;
};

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
        for (const auto & [name, value] : uri.getQueryParameters())
            record.query[name] = value;
        record.body.assign(std::istreambuf_iterator<char>(request.stream()), std::istreambuf_iterator<char>());

        String path = uri.getPath();
        if (!path.empty() && path.front() == '/')
            path.erase(0, 1);

        String blob_key;
        if (const auto slash = path.find('/'); slash != String::npos)
            blob_key = path.substr(slash + 1);

        state->record(record);

        if (record.method == Poco::Net::HTTPRequest::HTTP_PUT)
        {
            if (record.query.contains("comp") && record.query.at("comp") == "block")
            {
                if (record.query.contains("blockid"))
                    state->putBlock(blob_key, record.query.at("blockid"), record.body);
                response.setStatus(Poco::Net::HTTPResponse::HTTP_CREATED);
                response.send();
                return;
            }

            if (record.query.contains("comp") && record.query.at("comp") == "blocklist")
            {
                const auto block_ids = parseBlockIdsFromBlockList(record.body);
                state->commitBlocks(blob_key, block_ids);
                response.setStatus(Poco::Net::HTTPResponse::HTTP_CREATED);
                response.send();
                return;
            }

            state->putBlob(blob_key, record.body);
            response.setStatus(Poco::Net::HTTPResponse::HTTP_CREATED);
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

size_t countPutRequestsWithoutComp(const std::vector<RequestRecord> & requests)
{
    size_t count = 0;
    for (const auto & r : requests)
    {
        if (r.method == Poco::Net::HTTPRequest::HTTP_PUT && !r.query.contains("comp"))
            ++count;
    }
    return count;
}

size_t countPutRequestsWithComp(const std::vector<RequestRecord> & requests, const String & comp)
{
    size_t count = 0;
    for (const auto & r : requests)
    {
        if (r.method == Poco::Net::HTTPRequest::HTTP_PUT && r.query.contains("comp") && r.query.at("comp") == comp)
            ++count;
    }
    return count;
}

}

TEST(AzureWritableFileTest, SmallUploadUsesSinglePut)
{
    MockAzureServer server;
    auto state = server.getState();
    auto client = std::make_shared<AzureBlobClient>(makeConfig(server), true);

    WriteSettings settings;
    settings.upload_part_size = 4;
    settings.max_single_part_upload_size = 64;
    AzureWritableFile file(client, "small.txt", settings);

    String payload = "hello-azure";
    ASSERT_EQ(file.write(payload.data(), payload.size()), static_cast<ssize_t>(payload.size()));
    ASSERT_EQ(file.fsync(), 0);

    const auto stored = state->getBlob("root/small.txt");
    ASSERT_TRUE(stored.has_value());
    ASSERT_EQ(stored.value(), payload);

    const auto requests = state->getRequests();
    ASSERT_EQ(countPutRequestsWithoutComp(requests), 1);
    ASSERT_EQ(countPutRequestsWithComp(requests, "block"), 0);
    ASSERT_EQ(countPutRequestsWithComp(requests, "blocklist"), 0);
}

TEST(AzureWritableFileTest, MultipartUploadPutsBlocksThenCommitsBlockList)
{
    MockAzureServer server;
    auto state = server.getState();
    auto client = std::make_shared<AzureBlobClient>(makeConfig(server), true);

    WriteSettings settings;
    settings.upload_part_size = 4;
    settings.max_single_part_upload_size = 6;
    AzureWritableFile file(client, "multipart.txt", settings);

    String p0 = "aaaaa";
    String p1 = "bbbbb";
    String p2 = "cccccccc";
    String p3 = "ddddd";

    ASSERT_EQ(file.write(p0.data(), p0.size()), static_cast<ssize_t>(p0.size()));
    ASSERT_EQ(file.write(p1.data(), p1.size()), static_cast<ssize_t>(p1.size()));
    ASSERT_EQ(file.write(p2.data(), p2.size()), static_cast<ssize_t>(p2.size()));
    ASSERT_EQ(file.write(p3.data(), p3.size()), static_cast<ssize_t>(p3.size()));
    ASSERT_EQ(file.fsync(), 0);

    const auto stored = state->getBlob("root/multipart.txt");
    ASSERT_TRUE(stored.has_value());
    ASSERT_EQ(stored.value(), p0 + p1 + p2 + p3);

    const auto requests = state->getRequests();
    ASSERT_GE(countPutRequestsWithComp(requests, "block"), 2);
    ASSERT_EQ(countPutRequestsWithComp(requests, "blocklist"), 1);
    ASSERT_TRUE(!requests.empty());
    ASSERT_TRUE(requests.back().query.contains("comp"));
    ASSERT_EQ(requests.back().query.at("comp"), "blocklist");
}

}
