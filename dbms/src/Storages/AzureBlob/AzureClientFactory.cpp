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

#include <Storages/AzureBlob/AzureClientFactory.h>
#include <Storages/AzureBlob/AzureBlobClient.h>
#include <Storages/Remote/DisaggConfigFetcher.h>

#include <Common/Exception.h>
#include <common/logger_useful.h>

#include <chrono>
#include <thread>

namespace DB::ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace DB::Azure
{

ClientFactory & ClientFactory::instance()
{
    static ClientFactory ret;
    return ret;
}

void ClientFactory::init(const StorageAzureBlobConfig & config_, bool mock)
{
    std::unique_lock lock_init(mtx_init);
    if (client_is_inited)
        return;

    if (!log)
        log = Logger::get("AzureBlobClientFactory");

    config = config_;
    mock_client = mock;

    if (config.container.empty())
    {
        LOG_INFO(log, "container is not specified, Azure Blob client will be inited later");
        return;
    }

    shared_client = std::make_shared<AzureBlobClient>(config, mock_client);
    client_is_inited = true;
}

void ClientFactory::enable(bool check_requirements, const LoggerPtr & log_)
{
    std::unique_lock lock_init(mtx_init);
    log = log_;
    config.enable(check_requirements, log);
}

void ClientFactory::disable()
{
    std::unique_lock lock_init(mtx_init);
    config.disable();
}

void ClientFactory::setKVCluster(pingcap::kv::Cluster * kv_cluster_)
{
    std::unique_lock lock_init(mtx_init);
    kv_cluster = kv_cluster_;
}

bool ClientFactory::isEnabled() const
{
    std::unique_lock lock_init(mtx_init);
    return config.isAzureEnabled();
}

StorageAzureBlobConfig ClientFactory::getConfigCopy() const
{
    std::unique_lock lock_init(mtx_init);
    return config;
}

std::shared_ptr<AzureBlobClient> ClientFactory::sharedClient()
{
    if (client_is_inited)
        return shared_client;

    return initClientFromWriteNode();
}

std::shared_ptr<AzureBlobClient> ClientFactory::initClientFromWriteNode()
{
    std::unique_lock lock_init(mtx_init);
    if (!config.isAzureEnabled())
        throw Exception("Azure Blob client is disabled", ErrorCodes::LOGICAL_ERROR);

    if (client_is_inited)
        return shared_client;

    using namespace std::chrono_literals;
    while (kv_cluster == nullptr)
    {
        lock_init.unlock();
        LOG_INFO(log, "waiting for kv_cluster init");
        std::this_thread::sleep_for(1s);
        lock_init.lock();
    }

    const auto disagg_config = fetchDisaggConfigFromWriteNode(kv_cluster, log);
    const bool is_azure_config_compatible
        = disagg_config.remote_store_type() == disaggregated::REMOTE_STORE_AZURE_BLOB
        || (disagg_config.remote_store_type() == disaggregated::REMOTE_STORE_UNKNOWN
            && disagg_config.has_azure_config());
    if (!is_azure_config_compatible)
        throw Exception(fmt::format("unexpected remote store type for Azure: {}", disagg_config.ShortDebugString()), ErrorCodes::LOGICAL_ERROR);
    if (!disagg_config.has_azure_config())
        throw Exception(fmt::format("missing azure config from write node: {}", disagg_config.ShortDebugString()), ErrorCodes::LOGICAL_ERROR);

    config.endpoint = disagg_config.azure_config().endpoint();
    config.container = disagg_config.azure_config().container();
    config.root = disagg_config.azure_config().root();
    config.auth = disagg_config.azure_config().auth();
    config.sas_token = disagg_config.azure_config().sas_token();

    if (config.container.empty())
        throw Exception("Azure Blob client is not initialized (empty container)", ErrorCodes::LOGICAL_ERROR);

    if (!log)
        log = Logger::get("AzureBlobClientFactory");

    shared_client = std::make_shared<AzureBlobClient>(config, mock_client);
    client_is_inited = true;
    return shared_client;
}

} // namespace DB::Azure
