#pragma once

#include <Server/StorageConfigParser.h>
#include <kvproto/disaggregated.pb.h>

namespace DB
{

void fillGetDisaggConfigResponse(
    const TiFlashStorageConfig & storage_config,
    disaggregated::GetDisaggConfigResponse * response);

}
