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

#include <Core/Types.h>
#include <Storages/KVStore/Types.h>
#include <Storages/S3/S3Common.h>

#include <functional>
#include <memory>

namespace DB::S3
{

struct S3GCListedObject
{
    String key;
    Int64 size;
    Aws::Utils::DateTime last_modification;
};

class IS3GCListingOps
{
public:
    virtual ~IS3GCListingOps() = default;

    virtual std::vector<UInt64> listStoreIds() const = 0;

    virtual void listObjects(
        const String & prefix,
        const std::function<PageResult(const S3GCListedObject &)> & callback) const
        = 0;
};

using S3GCListingOpsPtr = std::shared_ptr<IS3GCListingOps>;

class S3GCListingOps final : public IS3GCListingOps
{
public:
    std::vector<UInt64> listStoreIds() const override;

    void listObjects(
        const String & prefix,
        const std::function<PageResult(const S3GCListedObject &)> & callback) const override;
};

} // namespace DB::S3
