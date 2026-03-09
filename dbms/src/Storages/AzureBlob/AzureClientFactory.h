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
#include <Common/nocopyable.h>
#include <Server/StorageConfigParser.h>
#include <Storages/AzureBlob/AzureCommon.h>

#include <atomic>
#include <memory>
#include <mutex>

namespace pingcap::kv
{
struct Cluster;
}

namespace DB::Azure
{

class ClientFactory
{
public:
    ~ClientFactory() = default;

    static ClientFactory & instance();

    void init(const StorageAzureBlobConfig & config, bool mock = false);

    void enable(bool check_requirements, const LoggerPtr & log);
    void disable();
    bool isEnabled() const;
    StorageAzureBlobConfig getConfigCopy() const;
    void setKVCluster(pingcap::kv::Cluster * kv_cluster_);
    std::shared_ptr<AzureBlobClient> sharedClient();

private:
    ClientFactory() = default;
    DISALLOW_COPY_AND_MOVE(ClientFactory);

private:
    std::shared_ptr<AzureBlobClient> initClientFromWriteNode();

private:
    std::atomic_bool client_is_inited = false;
    mutable std::mutex mtx_init;
    StorageAzureBlobConfig config;
    std::shared_ptr<AzureBlobClient> shared_client;
    pingcap::kv::Cluster * kv_cluster = nullptr;
    bool mock_client = false;
    LoggerPtr log;
};

} // namespace DB::Azure
