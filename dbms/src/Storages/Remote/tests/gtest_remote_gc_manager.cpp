#include <Storages/Remote/RemoteGCManager.h>

#include <Storages/S3/S3Filename.h>
#include <TiDB/MockOwnerManager.h>

#include <gtest/gtest.h>

#include <fmt/format.h>

#include <chrono>
#include <map>
#include <mutex>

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
        auto it = objects.find(String(key));
        if (it == objects.end())
            return RemoteObjectInfo{};
        return it->second;
    }

    std::string getRange(std::string_view, UInt64, UInt64) override { return {}; }

    void putFile(const String &, std::string_view key, const EncryptionPath &, const FileProviderPtr &) override
    {
        putWithMTime(key, std::chrono::system_clock::now());
    }

    void getToFile(std::string_view, const String &) override {}

    void putEmpty(std::string_view key) override { putWithMTime(key, std::chrono::system_clock::now()); }

    void remove(std::string_view key) override
    {
        std::lock_guard lock(mu);
        objects.erase(String(key));
    }

    void listPrefix(std::string_view prefix, std::function<bool(std::string_view key)> on_key) override
    {
        std::vector<String> keys;
        {
            std::lock_guard lock(mu);
            for (const auto & [key, _] : objects)
            {
                if (key.starts_with(prefix))
                    keys.emplace_back(key);
            }
        }

        for (const auto & key : keys)
        {
            if (!on_key(key))
                break;
        }
    }

    void putWithMTime(std::string_view key, std::chrono::system_clock::time_point mtime)
    {
        std::lock_guard lock(mu);
        objects[String(key)] = RemoteObjectInfo{.exist = true, .size = 0, .mtime = mtime};
    }

private:
    std::mutex mu;
    std::map<String, RemoteObjectInfo> objects;
};

TEST(RemoteGCManagerTest, DelmarkRemovesDataFileAndDelmark)
{
    auto owner = std::static_pointer_cast<MockOwnerManager>(OwnerManager::createMockOwner("owner_0"));
    owner->campaignOwner();

    auto object_store = std::make_shared<MemoryRemoteObjectStore>();
    const auto filename = S3::S3Filename::fromDMFileOID(
        S3::DMFileOID{.store_id = 1, .table_id = 42, .file_id = 100});
    const auto datafile_key = filename.toFullKey();
    object_store->putEmpty(fmt::format("{}/meta", datafile_key));
    object_store->putEmpty(fmt::format("{}/pack", datafile_key));

    const auto delmark_key = filename.toView().getDelMarkKey();
    object_store->putWithMTime(delmark_key, std::chrono::system_clock::now() - std::chrono::hours(2));

    RemoteGCConfig cfg;
    cfg.delmark_expired_hour = 1;
    RemoteGCManager manager(owner, object_store, cfg);

    ASSERT_TRUE(manager.runOnAllStores());
    ASSERT_FALSE(object_store->exists(fmt::format("{}/meta", datafile_key)));
    ASSERT_FALSE(object_store->exists(fmt::format("{}/pack", datafile_key)));
    ASSERT_FALSE(object_store->exists(delmark_key));
}

}
}
