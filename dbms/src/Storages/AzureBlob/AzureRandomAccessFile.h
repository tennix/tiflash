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

#include <Common/Logger.h>
#include <Core/Types.h>
#include <IO/BaseFile/RandomAccessFile.h>

#include <memory>
#include <optional>

namespace DB::Azure
{
class AzureBlobClient;

class AzureRandomAccessFile final : public RandomAccessFile
{
public:
    static RandomAccessFilePtr create(const String & remote_fname);

    AzureRandomAccessFile(
        std::shared_ptr<AzureBlobClient> client_ptr_,
        const String & remote_fname_);

    ~AzureRandomAccessFile() override = default;

    off_t seek(off_t offset, int whence) override;

    ssize_t read(char * buf, size_t size) override;

    ssize_t pread(char * buf, size_t size, off_t offset) const override;

    std::string getFileName() const override;

    std::string getInitialFileName() const override;

    int getFd() const override { return -1; }

    bool isClosed() const override { return is_closed; }

    void close() override { is_closed = true; }

private:
    void initializeIfNeeded();
    void validateSeekOffset(off_t offset) const;

    std::shared_ptr<AzureBlobClient> client_ptr;
    String remote_fname;
    off_t cur_offset = 0;
    std::optional<UInt64> content_length;
    bool is_closed = false;
    LoggerPtr log;
};

} // namespace DB::Azure
