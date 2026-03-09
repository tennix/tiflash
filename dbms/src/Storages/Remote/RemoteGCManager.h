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

#pragma once

#include <Common/Logger.h>
#include <Core/Types.h>
#include <Storages/BackgroundProcessingPool.h>
#include <Storages/Remote/IRemoteObjectStore.h>
#include <TiDB/OwnerManager.h>

#include <atomic>
#include <memory>

namespace DB
{
class Context;

struct RemoteGCConfig
{
    Int64 interval_seconds = 600;
    Int64 delmark_expired_hour = 1;
};

class RemoteGCManager
{
public:
    explicit RemoteGCManager(
        OwnerManagerPtr owner_manager_,
        std::shared_ptr<IRemoteObjectStore> object_store_,
        RemoteGCConfig config_);

    bool runOnAllStores();
    void shutdown() { shutdown_called = true; }

private:
    void runForStore(UInt64 gc_store_id);
    void cleanUnusedLocks(UInt64 gc_store_id);
    void tryCleanExpiredDataFiles(UInt64 gc_store_id);
    void removeDataFileIfDelmarkExpired(const String & datafile_key, const String & delmark_key);
    void physicalRemoveDataFile(const String & datafile_key);

private:
    OwnerManagerPtr owner_manager;
    std::shared_ptr<IRemoteObjectStore> object_store;
    std::atomic<bool> shutdown_called{false};
    RemoteGCConfig config;
    LoggerPtr log;
};

class RemoteGCManagerService
{
public:
    explicit RemoteGCManagerService(
        Context & context,
        OwnerManagerPtr owner_manager,
        std::shared_ptr<IRemoteObjectStore> object_store,
        const RemoteGCConfig & config);
    ~RemoteGCManagerService();

    void shutdown();

private:
    Context & global_ctx;
    std::unique_ptr<RemoteGCManager> manager;
    BackgroundProcessingPool::TaskHandle timer;
};

}
