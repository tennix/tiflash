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
#include <Storages/AzureBlob/AzureBlobClient.h>
#include <Storages/DeltaMerge/Remote/DataStore/DataStoreAzure.h>
#include <Storages/Page/V3/CheckpointFile/CheckpointFiles.h>
#include <Storages/Remote/AzureRemoteObjectStore.h>
#include <Storages/S3/S3Filename.h>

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

#include <fstream>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

namespace DB::DM::tests
{
namespace
{
class MockAzureState
{
public:
    void recordPutKey(String key)
    {
        std::lock_guard lock(mtx);
        put_keys.emplace_back(std::move(key));
    }

    std::vector<String> getPutKeys() const
    {
        std::lock_guard lock(mtx);
        return put_keys;
    }

private:
    mutable std::mutex mtx;
    std::vector<String> put_keys;
};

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

        if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_PUT)
        {
            state->recordPutKey(blob_key);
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
    cfg.max_connections = 16;
    return cfg;
}

size_t indexOf(const std::vector<String> & values, const String & key)
{
    for (size_t i = 0; i < values.size(); ++i)
    {
        if (values[i] == key)
            return i;
    }
    return values.size();
}

void writeFile(const String & file_path, const String & content)
{
    std::ofstream ofs(file_path, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(ofs.good());
    ofs << content;
    ASSERT_TRUE(ofs.good());
}

}

TEST(DataStoreAzureCheckpointTest, ManifestUploadedLast)
{
    MockAzureServer server;
    auto client = std::make_shared<Azure::AzureBlobClient>(makeConfig(server), true);
    auto object_store = std::make_shared<AzureRemoteObjectStore>(client);
    DM::Remote::DataStoreAzure data_store(nullptr, object_store);

    const auto dir = ::DB::tests::TiFlashTestEnv::getTemporaryPath("DataStoreAzureCheckpointTest");
    ::DB::tests::TiFlashTestEnv::tryRemovePath(dir, true);

    constexpr StoreID store_id = 456;
    constexpr UInt64 upload_seq = 99;
    constexpr size_t file_count = 3;

    Strings data_files;
    data_files.reserve(file_count);
    for (size_t i = 0; i < file_count; ++i)
    {
        auto path = dir + "/data_file_" + std::to_string(i);
        writeFile(path, "checkpoint-data-" + std::to_string(i));
        data_files.emplace_back(std::move(path));
    }
    const String manifest_file = dir + "/manifest";
    writeFile(manifest_file, "manifest");

    PS::V3::LocalCheckpointFiles checkpoint{.data_files = data_files, .manifest_file = manifest_file};
    ASSERT_TRUE(data_store.putCheckpointFiles(checkpoint, store_id, upload_seq));

    const auto put_keys = server.getState()->getPutKeys();
    ASSERT_FALSE(put_keys.empty());

    const String root = makeConfig(server).root;
    const String manifest_key = root + S3::S3Filename::newCheckpointManifest(store_id, upload_seq).toFullKey();
    const size_t manifest_pos = indexOf(put_keys, manifest_key);
    ASSERT_LT(manifest_pos, put_keys.size()) << "manifest key not uploaded: " << manifest_key;

    for (size_t i = 0; i < file_count; ++i)
    {
        const auto data = S3::S3Filename::newCheckpointData(store_id, upload_seq, i);
        const String data_key = root + data.toFullKey();
        const String lock_key = root + data.toView().getLockKey(store_id, upload_seq);

        const size_t data_pos = indexOf(put_keys, data_key);
        const size_t lock_pos = indexOf(put_keys, lock_key);
        ASSERT_LT(data_pos, put_keys.size()) << "data key not uploaded: " << data_key;
        ASSERT_LT(lock_pos, put_keys.size()) << "lock key not uploaded: " << lock_key;
        ASSERT_LT(data_pos, manifest_pos);
        ASSERT_LT(lock_pos, manifest_pos);
    }
}

}
