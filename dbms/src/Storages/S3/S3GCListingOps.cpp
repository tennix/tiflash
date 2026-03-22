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

#include <Storages/S3/S3GCListingOps.h>

#include <Storages/S3/S3Filename.h>

namespace DB::S3
{

std::vector<UInt64> S3GCListingOps::listStoreIds() const
{
    std::vector<UInt64> all_store_ids;
    auto client = S3::ClientFactory::instance().sharedTiFlashClient();
    S3::listPrefixWithDelimiter(*client, S3Filename::allStorePrefix(), "/", [&all_store_ids](const Aws::S3::Model::CommonPrefix & prefix) {
        const auto filename_view = S3FilenameView::fromStoreKeyPrefix(prefix.GetPrefix());
        RUNTIME_CHECK(filename_view.type == S3FilenameType::StorePrefix, prefix.GetPrefix());
        all_store_ids.emplace_back(filename_view.store_id);
        return PageResult{.num_keys = 1, .more = true};
    });
    return all_store_ids;
}

void S3GCListingOps::listObjects(
    const String & prefix,
    const std::function<PageResult(const S3GCListedObject &)> & callback) const
{
    auto client = S3::ClientFactory::instance().sharedTiFlashClient();
    S3::listPrefix(*client, prefix, [&](const Aws::S3::Model::Object & object) {
        return callback(S3GCListedObject{
            .key = object.GetKey(),
            .size = object.GetSize(),
            .last_modification = object.GetLastModified(),
        });
    });
}

} // namespace DB::S3
