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

#include <IO/FileProvider/FileProvider_fwd.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

namespace DB
{
struct EncryptionPath;
}

namespace DB::DM::Remote
{

struct ObjectStorageObjectInfo
{
    bool exist = false;
    std::int64_t size = 0;
    std::chrono::system_clock::time_point last_modification_time;
};

class IObjectStorage
{
public:
    virtual ~IObjectStorage() = default;

    virtual void uploadFile(
        const std::string & local_fname,
        const std::string & remote_fname,
        const EncryptionPath & encryption_path,
        const FileProviderPtr & file_provider)
        = 0;

    virtual void uploadEmptyFile(const std::string & remote_fname, std::string_view tagging) = 0;

    virtual void downloadFile(const std::string & local_fname, const std::string & remote_fname) = 0;

    virtual ObjectStorageObjectInfo tryGetObjectInfo(const std::string & remote_fname) = 0;

    virtual void rewriteObjectWithTagging(const std::string & remote_fname, std::string_view tagging) = 0;
};

using IObjectStoragePtr = std::shared_ptr<IObjectStorage>;

} // namespace DB::DM::Remote
