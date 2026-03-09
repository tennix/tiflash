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

#include <Flash/Disaggregated/RemoteLockService.h>
#include <Storages/DeltaMerge/File/DMFile.h>
#include <Storages/Remote/IRemoteObjectStore.h>
#include <Storages/S3/S3Filename.h>
#include <TiDB/MockOwnerManager.h>

#include <gtest/gtest.h>

#include <memory>
#include <mutex>
#include <set>

namespace DB::tests
{
namespace
{

class MemoryRemoteObjectStore : public IRemoteObjectStore
{
public:
    RemoteObjectInfo head(std::string_view key) override
    {
        std::lock_guard lock(mu);
        return RemoteObjectInfo{.exist = keys.contains(String(key)), .size = 0, .mtime = {}};
    }

    std::string getRange(std::string_view, UInt64, UInt64) override { return {}; }

    void putFile(const String &, std::string_view key, const EncryptionPath &, const FileProviderPtr &) override
    {
        std::lock_guard lock(mu);
        keys.emplace(key);
    }

    void getToFile(std::string_view, const String &) override {}

    void putEmpty(std::string_view key) override
    {
        std::lock_guard lock(mu);
        keys.emplace(key);
    }

    void remove(std::string_view key) override
    {
        std::lock_guard lock(mu);
        keys.erase(String(key));
    }

    void listPrefix(std::string_view prefix, std::function<bool(std::string_view key)> on_key) override
    {
        std::lock_guard lock(mu);
        for (const auto & key : keys)
        {
            if (!key.starts_with(prefix))
                continue;
            if (!on_key(key))
                break;
        }
    }

private:
    std::mutex mu;
    std::set<String> keys;
};

TEST(RemoteLockServiceTest, AzureAddLockAndMarkDelete)
{
    auto owner = std::static_pointer_cast<MockOwnerManager>(OwnerManager::createMockOwner("owner_0"));
    owner->campaignOwner();

    auto object_store = std::make_shared<MemoryRemoteObjectStore>();
    constexpr UInt64 store_id = 1;
    constexpr Int64 table_id = 1;
    constexpr UInt64 file_id = 42;
    const auto data_filename = S3::S3Filename::fromDMFileOID(
        S3::DMFileOID{.store_id = store_id, .table_id = table_id, .file_id = file_id});
    const auto data_file_key = data_filename.toFullKey();

    object_store->putEmpty(fmt::format("{}/{}", data_file_key, DM::DMFileMetaV2::metaFileName()));

    RemoteLockService lock_service(owner, object_store, RemoteScheme::AzureBlob);

    {
        disaggregated::TryAddLockRequest request;
        request.set_data_file_key(data_file_key);
        request.set_lock_store_id(10);
        request.set_lock_seq(99);
        disaggregated::TryAddLockResponse response;

        auto status = lock_service.tryAddLock(&request, &response);
        ASSERT_TRUE(status.ok()) << status.error_message();
        ASSERT_TRUE(response.result().has_success()) << response.ShortDebugString();
        ASSERT_TRUE(object_store->exists(data_filename.toView().getLockKey(10, 99)));
    }

    {
        const auto another_data = S3::S3Filename::fromDMFileOID(
            S3::DMFileOID{.store_id = store_id, .table_id = table_id, .file_id = file_id + 1});
        const auto another_data_file_key = another_data.toFullKey();
        object_store->putEmpty(fmt::format("{}/{}", another_data_file_key, DM::DMFileMetaV2::metaFileName()));

        disaggregated::TryMarkDeleteRequest request;
        request.set_data_file_key(another_data_file_key);
        disaggregated::TryMarkDeleteResponse response;

        auto status = lock_service.tryMarkDelete(&request, &response);
        ASSERT_TRUE(status.ok()) << status.error_message();
        ASSERT_TRUE(response.result().has_success()) << response.ShortDebugString();
        ASSERT_TRUE(object_store->exists(another_data.toView().getDelMarkKey()));
    }
}

} // namespace
} // namespace DB::tests
