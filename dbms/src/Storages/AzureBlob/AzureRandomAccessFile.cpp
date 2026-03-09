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

#include <Common/Exception.h>
#include <Storages/AzureBlob/AzureBlobClient.h>
#include <Storages/AzureBlob/AzureClientFactory.h>
#include <Storages/AzureBlob/AzureRandomAccessFile.h>
#include <common/logger_useful.h>

namespace DB::ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int FILE_DOESNT_EXIST;
}

namespace DB::Azure
{

RandomAccessFilePtr AzureRandomAccessFile::create(const String & remote_fname)
{
    return std::make_shared<AzureRandomAccessFile>(
        ClientFactory::instance().sharedClient(),
        remote_fname);
}

AzureRandomAccessFile::AzureRandomAccessFile(
    std::shared_ptr<AzureBlobClient> client_ptr_,
    const String & remote_fname_)
    : client_ptr(std::move(client_ptr_))
    , remote_fname(remote_fname_)
    , log(Logger::get("AzureRandomAccessFile"))
{
    RUNTIME_CHECK(client_ptr != nullptr);

    if (!remote_fname.empty() && remote_fname.front() == '/')
        remote_fname.erase(0, 1);
}

void AzureRandomAccessFile::initializeIfNeeded()
{
    if (content_length.has_value())
        return;

    const auto head = client_ptr->head(remote_fname);
    if (!head.exists)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Azure blob does not exist: {}", remote_fname);

    content_length = static_cast<UInt64>(std::max<Int64>(head.size, 0));
}

void AzureRandomAccessFile::validateSeekOffset(off_t offset) const
{
    if (offset < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Seek position is out of bounds: offset={}", offset);

    if (!content_length.has_value())
        return;

    if (static_cast<UInt64>(offset) > content_length.value())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Seek position is out of bounds: offset={} content_length={}",
            offset,
            content_length.value());
}

off_t AzureRandomAccessFile::seek(off_t offset, int whence)
{
    if (whence != SEEK_SET)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "AzureRandomAccessFile only supports SEEK_SET");

    initializeIfNeeded();
    validateSeekOffset(offset);

    cur_offset = offset;
    return cur_offset;
}

ssize_t AzureRandomAccessFile::read(char * buf, size_t size)
{
    if (size == 0)
        return 0;

    initializeIfNeeded();
    validateSeekOffset(cur_offset);

    const UInt64 available = content_length.value() > static_cast<UInt64>(cur_offset)
        ? (content_length.value() - static_cast<UInt64>(cur_offset))
        : 0;
    if (available == 0)
        return 0;

    const UInt64 to_read = std::min<UInt64>(static_cast<UInt64>(size), available);

    String data = client_ptr->getRange(remote_fname, static_cast<UInt64>(cur_offset), to_read);
    size_t bytes_read = data.size();
    if (bytes_read > 0)
    {
        memcpy(buf, data.data(), bytes_read);
        cur_offset += bytes_read;
    }
    return bytes_read;
}

ssize_t AzureRandomAccessFile::pread(char * buf, size_t size, off_t offset) const
{
    if (size == 0)
        return 0;

    const_cast<AzureRandomAccessFile *>(this)->initializeIfNeeded();
    const_cast<AzureRandomAccessFile *>(this)->validateSeekOffset(offset);

    const UInt64 available = content_length.value() > static_cast<UInt64>(offset)
        ? (content_length.value() - static_cast<UInt64>(offset))
        : 0;
    if (available == 0)
        return 0;

    const UInt64 to_read = std::min<UInt64>(static_cast<UInt64>(size), available);
    String data = client_ptr->getRange(remote_fname, static_cast<UInt64>(offset), to_read);
    size_t bytes_read = data.size();
    if (bytes_read > 0)
    {
        memcpy(buf, data.data(), bytes_read);
    }
    return bytes_read;
}

std::string AzureRandomAccessFile::getFileName() const
{
    return fmt::format("{}/{}", client_ptr->getConfig().container, remote_fname);
}

std::string AzureRandomAccessFile::getInitialFileName() const
{
    return remote_fname;
}

} // namespace DB::Azure
