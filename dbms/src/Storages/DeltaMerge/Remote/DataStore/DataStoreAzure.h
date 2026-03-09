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

#include <Storages/DeltaMerge/Remote/DataStore/DataStore.h>
#include <Storages/DeltaMerge/Remote/DataStore/DataStoreObjectStore.h>

namespace DB::DM::Remote
{

class DataStoreAzure final : public IDataStore
{
public:
    explicit DataStoreAzure(const FileProviderPtr & file_provider_);
    DataStoreAzure(const FileProviderPtr & file_provider_, std::shared_ptr<DB::IRemoteObjectStore> object_store);

    ~DataStoreAzure() override = default;

    void putDMFile(DMFilePtr local_dmfile, const S3::DMFileOID & oid, bool remove_local) override;

    void putDMFileLocalFiles(
        const String & local_dir,
        const std::vector<String> & local_files,
        const S3::DMFileOID & oid) override;

    IPreparedDMFileTokenPtr prepareDMFile(const S3::DMFileOID & oid, UInt64 page_id) override;

    IPreparedDMFileTokenPtr prepareDMFileByKey(const String & remote_key) override;

    bool putCheckpointFiles(const PS::V3::LocalCheckpointFiles & local_files, StoreID store_id, UInt64 upload_seq)
        override;

    std::unordered_map<String, DataFileInfo> getDataFilesInfo(const std::unordered_set<String> & lock_keys) override;

    void setTaggingsForKeys(const std::vector<String> & keys, std::string_view tagging) override;

private:
    std::unique_ptr<DataStoreObjectStore> impl;
};

} // namespace DB::DM::Remote
