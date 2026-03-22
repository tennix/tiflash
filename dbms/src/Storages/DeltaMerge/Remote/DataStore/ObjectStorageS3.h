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

#include <Storages/DeltaMerge/Remote/DataStore/ObjectStorage.h>

namespace DB::DM::Remote
{

class S3ObjectStorage final : public IObjectStorage
{
public:
    void uploadFile(
        const std::string & local_fname,
        const std::string & remote_fname,
        const EncryptionPath & encryption_path,
        const FileProviderPtr & file_provider) override;

    void uploadEmptyFile(const std::string & remote_fname, std::string_view tagging) override;

    void downloadFile(const std::string & local_fname, const std::string & remote_fname) override;

    ObjectStorageObjectInfo tryGetObjectInfo(const std::string & remote_fname) override;

    void rewriteObjectWithTagging(const std::string & remote_fname, std::string_view tagging) override;
};

} // namespace DB::DM::Remote
