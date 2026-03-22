// Copyright 2023 PingCAP, Inc.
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

#include <Storages/KVStore/Types.h>
#include <common/types.h>
#include <aws/core/utils/DateTime.h>

#include <memory>
#include <unordered_set>
#include <vector>

namespace DB
{
class Logger;
using LoggerPtr = std::shared_ptr<Logger>;
}

namespace DB::S3
{

struct CheckpointManifestObject
{
    String key;
    Aws::Utils::DateTime last_modification;
};

class ICheckpointManifestStore
{
public:
    virtual ~ICheckpointManifestStore() = default;

    virtual std::vector<CheckpointManifestObject> listManifests(StoreID store_id) const = 0;

    virtual std::unordered_set<String> readLocksFromManifests(const Strings & manifest_keys, const LoggerPtr & store_logger)
        const = 0;

    virtual void deleteManifest(const String & manifest_key) const = 0;
};

using CheckpointManifestStorePtr = std::shared_ptr<ICheckpointManifestStore>;

class S3CheckpointManifestStore final : public ICheckpointManifestStore
{
public:
    std::vector<CheckpointManifestObject> listManifests(StoreID store_id) const override;

    std::unordered_set<String> readLocksFromManifests(const Strings & manifest_keys, const LoggerPtr & store_logger)
        const override;

    void deleteManifest(const String & manifest_key) const override;
};

} // namespace DB::S3
