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

#include <Storages/DeltaMerge/Remote/DataStore/DataStoreAzure.h>

#include <Storages/Remote/AzureRemoteObjectStore.h>

namespace DB::DM::Remote
{

DataStoreAzure::DataStoreAzure(const FileProviderPtr & file_provider_)
    : impl(std::make_unique<DataStoreObjectStore>(
        file_provider_,
        std::make_shared<AzureRemoteObjectStore>(),
        RemoteScheme::AzureBlob))
{}

DataStoreAzure::DataStoreAzure(const FileProviderPtr & file_provider_, std::shared_ptr<DB::IRemoteObjectStore> object_store)
    : impl(std::make_unique<DataStoreObjectStore>(file_provider_, std::move(object_store), RemoteScheme::AzureBlob))
{}

void DataStoreAzure::putDMFile(DMFilePtr local_dmfile, const S3::DMFileOID & oid, bool remove_local)
{
    impl->putDMFile(std::move(local_dmfile), oid, remove_local);
}

void DataStoreAzure::putDMFileLocalFiles(
    const String & local_dir,
    const std::vector<String> & local_files,
    const S3::DMFileOID & oid)
{
    impl->putDMFileLocalFiles(local_dir, local_files, oid);
}

bool DataStoreAzure::putCheckpointFiles(
    const PS::V3::LocalCheckpointFiles & local_files,
    StoreID store_id,
    UInt64 upload_seq)
{
    return impl->putCheckpointFiles(local_files, store_id, upload_seq);
}

std::unordered_map<String, IDataStore::DataFileInfo> DataStoreAzure::getDataFilesInfo(
    const std::unordered_set<String> & lock_keys)
{
    return impl->getDataFilesInfo(lock_keys);
}

void DataStoreAzure::setTaggingsForKeys(const std::vector<String> & keys, std::string_view tagging)
{
    impl->setTaggingsForKeys(keys, tagging);
}

IPreparedDMFileTokenPtr DataStoreAzure::prepareDMFile(const S3::DMFileOID & oid, UInt64 page_id)
{
    return impl->prepareDMFile(oid, page_id);
}

IPreparedDMFileTokenPtr DataStoreAzure::prepareDMFileByKey(const String & remote_key)
{
    return impl->prepareDMFileByKey(remote_key);
}

} // namespace DB::DM::Remote
