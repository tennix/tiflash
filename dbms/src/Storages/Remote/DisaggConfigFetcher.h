#pragma once

#include <Common/Logger.h>
#include <kvproto/disaggregated.pb.h>

namespace pingcap::kv
{
struct Cluster;
}

namespace DB
{

disaggregated::GetDisaggConfigResponse fetchDisaggConfigFromWriteNode(
    pingcap::kv::Cluster * kv_cluster,
    const LoggerPtr & log);

}
