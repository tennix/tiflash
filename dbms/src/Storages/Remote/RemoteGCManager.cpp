#include <Storages/Remote/RemoteGCManager.h>

#include <Interpreters/Context.h>
#include <Storages/S3/S3Filename.h>
#include <common/logger_useful.h>
#include <fmt/format.h>

#include <algorithm>
#include <chrono>
#include <unordered_set>

namespace DB
{

RemoteGCManager::RemoteGCManager(
    OwnerManagerPtr owner_manager_,
    std::shared_ptr<IRemoteObjectStore> object_store_,
    RemoteGCConfig config_)
    : owner_manager(std::move(owner_manager_))
    , object_store(std::move(object_store_))
    , config(config_)
    , log(Logger::get())
{}

bool RemoteGCManager::runOnAllStores()
{
    if (!owner_manager->isOwner())
        return false;

    std::unordered_set<UInt64> store_id_set;
    object_store->listPrefix(S3::S3Filename::allStorePrefix(), [&](std::string_view key) {
        if (shutdown_called)
            return false;
        if (key.empty() || key[0] != 's')
            return true;
        auto slash_pos = key.find('/');
        if (slash_pos == std::string_view::npos)
            return true;
        auto prefix = String(key.substr(0, slash_pos + 1));
        const auto store_view = S3::S3FilenameView::fromStoreKeyPrefix(prefix);
        if (store_view.type == S3::S3FilenameType::StorePrefix)
            store_id_set.emplace(store_view.store_id);
        return true;
    });

    std::vector<UInt64> store_ids(store_id_set.begin(), store_id_set.end());
    std::sort(store_ids.begin(), store_ids.end());
    LOG_INFO(log, "RemoteGC runOnAllStores, store_ids={}", store_ids);

    for (const auto gc_store_id : store_ids)
    {
        if (shutdown_called)
            break;
        if (!owner_manager->isOwner())
            break;
        runForStore(gc_store_id);
    }

    return true;
}

void RemoteGCManager::runForStore(UInt64 gc_store_id)
{
    auto store_log = log->getChild(fmt::format("gc_store_id={}", gc_store_id));
    LOG_INFO(store_log, "RemoteGC start");
    cleanUnusedLocks(gc_store_id);
    tryCleanExpiredDataFiles(gc_store_id);
    LOG_INFO(store_log, "RemoteGC done");
}

void RemoteGCManager::cleanUnusedLocks(UInt64 gc_store_id)
{
    const auto lock_prefix = fmt::format("{}s{}/", S3::S3Filename::getLockPrefix(), gc_store_id);
    size_t keys_processed = 0;
    object_store->listPrefix(lock_prefix, [&](std::string_view key) {
        if (shutdown_called)
            return false;

        ++keys_processed;
        const auto lock_key = String(key);
        const auto lock_view = S3::S3FilenameView::fromKey(lock_key);
        if (!lock_view.isLockFile())
            return true;

        const auto lock_info = lock_view.getLockInfo();
        if (lock_info.store_id != gc_store_id)
            return true;

        object_store->remove(lock_key);

        const auto datafile_view = lock_view.asDataFile();
        const auto delmark_key = datafile_view.getDelMarkKey();
        if (!object_store->exists(delmark_key))
            object_store->putEmpty(delmark_key);
        return true;
    });
    LOG_INFO(log, "cleanUnusedLocks done, gc_store_id={} keys_processed={}", gc_store_id, keys_processed);
}

void RemoteGCManager::tryCleanExpiredDataFiles(UInt64 gc_store_id)
{
    const auto data_prefix = S3::S3Filename::fromStoreId(gc_store_id).toDataPrefix();
    size_t keys_processed = 0;
    object_store->listPrefix(data_prefix, [&](std::string_view key) {
        if (shutdown_called)
            return false;

        ++keys_processed;
        const auto delmark_key = String(key);
        const auto view = S3::S3FilenameView::fromKey(delmark_key);
        if (!view.isDelMark())
            return true;

        const auto datafile_key = view.asDataFile().toFullKey();
        removeDataFileIfDelmarkExpired(datafile_key, delmark_key);
        return true;
    });
    LOG_INFO(log, "tryCleanExpiredDataFiles done, gc_store_id={} keys_processed={}", gc_store_id, keys_processed);
}

void RemoteGCManager::removeDataFileIfDelmarkExpired(const String & datafile_key, const String & delmark_key)
{
    const auto delmark_info = object_store->head(delmark_key);
    if (!delmark_info.exist)
        return;

    const auto now = std::chrono::system_clock::now();
    const auto mtime = delmark_info.mtime;
    if (mtime.time_since_epoch().count() <= 0)
    {
        LOG_INFO(log, "skip delmark without mtime, key={}", delmark_key);
        return;
    }

    const auto diff = now - mtime;
    const auto threshold = std::chrono::hours(config.delmark_expired_hour);
    if (diff <= threshold)
        return;

    physicalRemoveDataFile(datafile_key);
    object_store->remove(delmark_key);
    LOG_INFO(log, "delmark expired and deleted, datafile_key={} delmark_key={}", datafile_key, delmark_key);
}

void RemoteGCManager::physicalRemoveDataFile(const String & datafile_key)
{
    const auto view = S3::S3FilenameView::fromKey(datafile_key);
    RUNTIME_CHECK(view.isDataFile(), datafile_key);

    if (!view.isDMFile())
    {
        object_store->remove(datafile_key);
        return;
    }

    std::vector<String> sub_keys;
    object_store->listPrefix(datafile_key + "/", [&](std::string_view key) {
        sub_keys.emplace_back(key);
        return true;
    });
    for (const auto & key : sub_keys)
        object_store->remove(key);
}

RemoteGCManagerService::RemoteGCManagerService(
    Context & context,
    OwnerManagerPtr owner_manager,
    std::shared_ptr<IRemoteObjectStore> object_store,
    const RemoteGCConfig & config)
    : global_ctx(context.getGlobalContext())
{
    manager = std::make_unique<RemoteGCManager>(std::move(owner_manager), std::move(object_store), config);
    timer = global_ctx.getBackgroundPool().addTask(
        [this]() { return manager->runOnAllStores(); },
        false,
        config.interval_seconds * 1000);
}

RemoteGCManagerService::~RemoteGCManagerService()
{
    shutdown();
}

void RemoteGCManagerService::shutdown()
{
    if (manager)
        manager->shutdown();

    if (timer)
    {
        global_ctx.getBackgroundPool().removeTask(timer);
        timer = nullptr;
        manager = nullptr;
    }
}

}
