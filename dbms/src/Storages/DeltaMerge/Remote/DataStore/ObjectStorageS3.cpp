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

#include <Storages/DeltaMerge/Remote/DataStore/ObjectStorageS3.h>

#include <Storages/S3/S3Common.h>

namespace DB::DM::Remote
{

void S3ObjectStorage::uploadFile(
    const std::string & local_fname,
    const std::string & remote_fname,
    const EncryptionPath & encryption_path,
    const FileProviderPtr & file_provider)
{
    auto s3_client = S3::ClientFactory::instance().sharedTiFlashClient();
    S3::uploadFile(*s3_client, local_fname, remote_fname, encryption_path, file_provider);
}

void S3ObjectStorage::uploadEmptyFile(const std::string & remote_fname, std::string_view tagging)
{
    auto s3_client = S3::ClientFactory::instance().sharedTiFlashClient();
    S3::uploadEmptyFile(*s3_client, remote_fname, String(tagging));
}

void S3ObjectStorage::downloadFile(const std::string & local_fname, const std::string & remote_fname)
{
    auto s3_client = S3::ClientFactory::instance().sharedTiFlashClient();
    S3::downloadFile(*s3_client, local_fname, remote_fname);
}

ObjectStorageObjectInfo S3ObjectStorage::tryGetObjectInfo(const std::string & remote_fname)
{
    auto s3_client = S3::ClientFactory::instance().sharedTiFlashClient();
    auto object_info = S3::tryGetObjectInfo(*s3_client, remote_fname);
    return ObjectStorageObjectInfo{
        .exist = object_info.exist,
        .size = object_info.size,
        .last_modification_time = object_info.last_modification_time.UnderlyingTimestamp(),
    };
}

void S3ObjectStorage::rewriteObjectWithTagging(const std::string & remote_fname, std::string_view tagging)
{
    auto s3_client = S3::ClientFactory::instance().sharedTiFlashClient();
    S3::rewriteObjectWithTagging(*s3_client, remote_fname, String(tagging));
}

} // namespace DB::DM::Remote
