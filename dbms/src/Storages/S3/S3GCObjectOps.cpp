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

#include <Storages/S3/S3GCObjectOps.h>

namespace DB::S3
{

ObjectInfo S3GCObjectOps::tryGetObjectInfo(const String & key) const
{
    auto client = S3::ClientFactory::instance().sharedTiFlashClient();
    return S3::tryGetObjectInfo(*client, key);
}

void S3GCObjectOps::deleteObject(const String & key) const
{
    auto client = S3::ClientFactory::instance().sharedTiFlashClient();
    S3::deleteObject(*client, key);
}

void S3GCObjectOps::rewriteObjectWithTagging(const String & key, std::string_view tagging) const
{
    auto client = S3::ClientFactory::instance().sharedTiFlashClient();
    S3::rewriteObjectWithTagging(*client, key, String(tagging));
}

} // namespace DB::S3
