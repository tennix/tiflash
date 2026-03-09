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

#include <Common/Exception.h>
#include <Common/Logger.h>
#include <Core/Types.h>
#include <IO/BaseFile/WritableFile.h>

#include <memory>
#include <vector>

namespace DB::ErrorCodes
{
extern const int NOT_IMPLEMENTED;
}

namespace DB::Azure
{
class AzureBlobClient;

struct WriteSettings
{
    size_t upload_part_size = 16 * 1024 * 1024;
    size_t max_single_part_upload_size = 32 * 1024 * 1024;
};

class AzureWritableFile final : public WritableFile
{
public:
    static std::shared_ptr<AzureWritableFile> create(const String & remote_fname_);

    AzureWritableFile(
        std::shared_ptr<AzureBlobClient> client_ptr_,
        const String & remote_fname_,
        const WriteSettings & write_settings_);

    ~AzureWritableFile() override = default;

    ssize_t write(char * buf, size_t size) override;

    ssize_t pwrite(char *, size_t, off_t) override
    {
        throw Exception("AzureWritableFile not support pwrite", ErrorCodes::NOT_IMPLEMENTED);
    }

    off_t seek(off_t, int) const override
    {
        throw Exception("AzureWritableFile not support seek", ErrorCodes::NOT_IMPLEMENTED);
    }

    std::string getFileName() const override;
    int getFd() const override { return -1; }

    void open() override { throw Exception("AzureWritableFile not support open", ErrorCodes::NOT_IMPLEMENTED); }

    void close() override { is_close = true; }
    bool isClosed() const override { return is_close; }

    int fsync() override;

    int ftruncate(off_t) override
    {
        throw Exception("AzureWritableFile not support ftruncate", ErrorCodes::NOT_IMPLEMENTED);
    }

    void hardLink(const std::string &) override
    {
        throw Exception("AzureWritableFile not support hardLink", ErrorCodes::NOT_IMPLEMENTED);
    }

private:
    static String normalizeKey(std::string_view key);

    void allocateBuffer();
    void writeBlock();
    void finalize();

    static String buildBlockId(size_t part_number);

private:
    std::shared_ptr<AzureBlobClient> client_ptr;
    String remote_fname;
    const WriteSettings write_settings;

    String temporary_buffer;
    size_t last_part_size = 0;
    size_t part_number = 0;
    UInt64 total_write_bytes = 0;

    std::vector<String> block_ids;

    LoggerPtr log;

    bool use_block_upload = false;
    bool is_finalized = false;
    bool is_close = false;
};

}
