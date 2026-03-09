#include <Storages/Remote/DisaggConfigFetcher.h>

#include <Common/Exception.h>
#include <common/logger_useful.h>
#include <pingcap/kv/Cluster.h>
#include <pingcap/kv/RegionCache.h>
#include <pingcap/kv/Rpc.h>
#include <pingcap/kv/internal/type_traits.h>

#include <chrono>
#include <thread>

namespace DB
{

disaggregated::GetDisaggConfigResponse fetchDisaggConfigFromWriteNode(
    pingcap::kv::Cluster * kv_cluster,
    const LoggerPtr & log)
{
    using namespace std::chrono_literals;

    while (true)
    {
        auto stores = kv_cluster->pd_client->getAllStores(true);
        for (const auto & store : stores)
        {
            std::map<std::string, std::string> labels;
            for (const auto & label : store.labels())
                labels[label.key()] = label.value();

            const auto & send_address = store.address();
            if (!pingcap::kv::labelFilterOnlyTiFlashWriteNode(labels))
            {
                LOG_INFO(
                    log,
                    "get disagg config ignore store by label, store_id={} address={}",
                    store.id(),
                    send_address);
                continue;
            }

            try
            {
                pingcap::kv::RpcCall<pingcap::kv::RPC_NAME(GetDisaggConfig)> rpc(kv_cluster->rpc_client, send_address);

                grpc::ClientContext client_context;
                rpc.setClientContext(client_context, 2);
                disaggregated::GetDisaggConfigRequest req;
                disaggregated::GetDisaggConfigResponse resp;
                auto status = rpc.call(&client_context, req, &resp);
                if (!status.ok())
                {
                    std::string extra_msg = "addr: " + send_address;
                    throw Exception(rpc.errMsg(status, extra_msg));
                }

                LOG_INFO(
                    log,
                    "get disagg config from write node, store_id={} address={} resp={}",
                    store.id(),
                    send_address,
                    resp.ShortDebugString());
                return resp;
            }
            catch (...)
            {
                tryLogCurrentException(
                    log,
                    fmt::format("failed to get disagg config, store_id={} address={}", store.id(), send_address));
            }
        }

        LOG_WARNING(log, "failed to get disagg config from all tiflash stores, retry");
        std::this_thread::sleep_for(2s);
    }
}

}
