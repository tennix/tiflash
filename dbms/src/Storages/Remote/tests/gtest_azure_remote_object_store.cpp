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

#include <Debug/TiFlashTestEnv.h>
#include <IO/FileProvider/EncryptionPath.h>
#include <Storages/AzureBlob/AzureBlobClient.h>
#include <Storages/Remote/AzureRemoteObjectStore.h>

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
#include <fstream>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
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
struct ListEntry
{
    String name;
    Int64 size = 0;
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

    std::optional<Int64> getBlobSize(const String & key) const
    {
        std::lock_guard lock(mutex);
        auto it = blobs.find(key);
        if (it == blobs.end())
            return std::nullopt;
        return static_cast<Int64>(it->second.size());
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

    std::vector<ListEntry> listByPrefix(const String & prefix) const
    {
        std::lock_guard lock(mutex);
        std::vector<ListEntry> entries;
        for (const auto & [key, value] : blobs)
        {
            if (startsWith(key, prefix))
                entries.push_back(ListEntry{key, static_cast<Int64>(value.size())});
        }
        std::sort(entries.begin(), entries.end(), [](const ListEntry & lhs, const ListEntry & rhs) {
            return lhs.name < rhs.name;
        });
        return entries;
    }

private:
    mutable std::mutex mutex;
    std::unordered_map<String, String> blobs;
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

        String path = uri.getPath();
        if (!path.empty() && path.front() == '/')
            path.erase(0, 1);

        String blob_key;
        const auto slash = path.find('/');
        if (slash != String::npos)
            blob_key = path.substr(slash + 1);

        std::map<String, String> query;
        for (const auto & [name, value] : uri.getQueryParameters())
            query[name] = value;

        String body{std::istreambuf_iterator<char>(request.stream()), std::istreambuf_iterator<char>()};

        if (query.contains("restype") && query.contains("comp") && query.at("restype") == "container" && query.at("comp") == "list")
        {
            const String prefix = query.contains("prefix") ? query.at("prefix") : "";
            const auto entries = state->listByPrefix(prefix);

            String payload = R"(<?xml version="1.0" encoding="utf-8"?><EnumerationResults><Blobs>)";
            for (const auto & entry : entries)
            {
                payload += "<Blob><Name>" + entry.name + "</Name><Properties><Content-Length>" + std::to_string(entry.size)
                    + "</Content-Length></Properties></Blob>";
            }
            payload += "</Blobs><NextMarker></NextMarker></EnumerationResults>";

            response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
            response.setContentType("application/xml");
            auto & out = response.send();
            out << payload;
            return;
        }

        if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_HEAD)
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

        if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_GET)
        {
            const auto range = parseRangeHeader(request.get("Range", ""));
            auto content = state->getBlobRange(blob_key, range);
            if (!content.has_value())
            {
                response.setStatus(Poco::Net::HTTPResponse::HTTP_NOT_FOUND);
                response.send();
                return;
            }
            response.setStatus(range.has_value() ? Poco::Net::HTTPResponse::HTTP_PARTIAL_CONTENT : Poco::Net::HTTPResponse::HTTP_OK);
            response.set("Content-Length", std::to_string(content->size()));
            auto & out = response.send();
            out << content.value();
            return;
        }

        if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_PUT)
        {
            state->putBlob(blob_key, body);
            response.setStatus(Poco::Net::HTTPResponse::HTTP_CREATED);
            response.send();
            return;
        }

        if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_DELETE)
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
    cfg.root = "tiflash_ut/";
    cfg.auth = "sas";
    cfg.sas_token = "sv=2025-01-05&sig=unit-test";
    cfg.azure_api_version = "2025-01-05";
    cfg.connection_timeout_ms = 5000;
    cfg.request_timeout_ms = 5000;
    cfg.max_connections = 8;
    return cfg;
}

}

TEST(AzureRemoteObjectStoreTest, PutEmptyExistsRemove)
{
    MockAzureServer server;
    auto client = std::make_shared<AzureBlobClient>(makeConfig(server), true);
    AzureRemoteObjectStore store(client);

    const String key = "/remote_object_store/empty";
    EXPECT_FALSE(store.exists(key));
    store.putEmpty(key);
    EXPECT_TRUE(store.exists(key));
    store.remove(key);
    EXPECT_FALSE(store.exists(key));
}

TEST(AzureRemoteObjectStoreTest, PutFileGetRangeGetToFileListPrefix)
{
    MockAzureServer server;
    auto state = server.getState();
    auto client = std::make_shared<AzureBlobClient>(makeConfig(server), true);
    AzureRemoteObjectStore store(client);

    const auto dir = ::DB::tests::TiFlashTestEnv::getTemporaryPath("AzureRemoteObjectStoreTest");
    ::DB::tests::TiFlashTestEnv::tryRemovePath(dir, true);

    const String local_src = dir + "/src";
    const String local_dst = dir + "/dst";
    const String data = "abcdefghijklmnopqrstuvwxyz";
    {
        std::ofstream ofs(local_src, std::ios::binary | std::ios::trunc);
        ASSERT_TRUE(ofs.good());
        ofs << data;
    }

    FileProviderPtr file_provider;
    EncryptionPath encryption_path(local_src, "src");
    const String key = "/remote_object_store/file";
    store.putFile(local_src, key, encryption_path, file_provider);

    auto uploaded = state->getBlob("tiflash_ut/remote_object_store/file");
    ASSERT_TRUE(uploaded.has_value());
    EXPECT_EQ(uploaded.value(), data);

    EXPECT_EQ(store.getRange(key, 2, 5), data.substr(2, 5));

    store.getToFile(key, local_dst);
    {
        std::ifstream ifs(local_dst, std::ios::binary);
        ASSERT_TRUE(ifs.good());
        const String downloaded{std::istreambuf_iterator<char>(ifs), std::istreambuf_iterator<char>()};
        EXPECT_EQ(downloaded, data);
    }

    const String prefix = "/remote_object_store/prefix/";
    const String k1 = prefix + "a";
    const String k2 = prefix + "b";
    store.putEmpty(k1);
    store.putEmpty(k2);

    std::vector<String> listed;
    store.listPrefix(prefix, [&](std::string_view k) {
        listed.emplace_back(k);
        return true;
    });

    EXPECT_NE(std::find(listed.begin(), listed.end(), "remote_object_store/prefix/a"), listed.end());
    EXPECT_NE(std::find(listed.begin(), listed.end(), "remote_object_store/prefix/b"), listed.end());
    for (const auto & k : listed)
    {
        EXPECT_FALSE(k.starts_with('/'));
        EXPECT_FALSE(k.starts_with("tiflash_ut/"));
    }
}

}
}
}
