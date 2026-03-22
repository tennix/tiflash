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

#include <Storages/S3/CheckpointManifestStore.h>

#include <Storages/Page/V3/CheckpointFile/CPManifestFileReader.h>
#include <Storages/S3/S3Common.h>
#include <Storages/S3/S3Filename.h>
#include <Storages/S3/S3RandomAccessFile.h>

namespace DB::S3
{

std::vector<CheckpointManifestObject> S3CheckpointManifestStore::listManifests(StoreID store_id) const
{
    const auto manifest_prefix = S3::S3Filename::fromStoreId(store_id).toManifestPrefix();
    auto client = S3::ClientFactory::instance().sharedTiFlashClient();

    std::vector<CheckpointManifestObject> manifests;
    S3::listPrefix(*client, manifest_prefix, [&](const Aws::S3::Model::Object & object) {
        manifests.emplace_back(CheckpointManifestObject{object.GetKey(), object.GetLastModified()});
        return DB::S3::PageResult{.num_keys = 1, .more = true};
    });
    return manifests;
}

std::unordered_set<String> S3CheckpointManifestStore::readLocksFromManifests(
    const Strings & manifest_keys,
    const LoggerPtr & store_logger) const
{
    std::unordered_set<String> locks;
    PS::V3::CheckpointProto::StringsInternMap strings_cache;
    using ManifestReader = DB::PS::V3::CPManifestFileReader;
    for (const auto & manifest_key : manifest_keys)
    {
        LOG_INFO(store_logger, "Reading manifest, key={}", manifest_key);
        auto manifest_file = S3RandomAccessFile::create(manifest_key);
        auto reader = ManifestReader::create(ManifestReader::Options{.plain_file = manifest_file});
        [[maybe_unused]] auto mf_prefix = reader->readPrefix();

        while (true)
        {
            auto part_edit = reader->readEdits(strings_cache);
            if (!part_edit)
                break;
        }

        while (true)
        {
            auto part_locks = reader->readLocks();
            if (!part_locks)
                break;
            locks.merge(part_locks.value());
        }
    }

    return locks;
}

void S3CheckpointManifestStore::deleteManifest(const String & manifest_key) const
{
    auto client = S3::ClientFactory::instance().sharedTiFlashClient();
    deleteObject(*client, manifest_key);
}

} // namespace DB::S3
