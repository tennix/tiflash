// Copyright 2026 PingCAP, Inc.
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

#include <common/types.h>

#include <chrono>
#include <mutex>

namespace DB::Azure
{

class ManagedIdentityTokenProvider
{
public:
    explicit ManagedIdentityTokenProvider(
        String endpoint_ = "http://169.254.169.254/metadata/identity/oauth2/token",
        String api_version_ = "2018-02-01",
        String resource_ = "https://storage.azure.com/");

    String getToken();
    String forceRefreshToken();

private:
    String getTokenImpl(bool force_refresh);
    bool shouldRefreshUnlocked() const;
    void reloadTokenUnlocked();
    static std::chrono::system_clock::time_point parseExpiresOn(const String & expires_on);

private:
    String endpoint;
    String api_version;
    String resource;

    mutable std::mutex mutex;
    String cached_token;
    std::chrono::system_clock::time_point expires_at = std::chrono::system_clock::time_point::min();
};

} // namespace DB::Azure
