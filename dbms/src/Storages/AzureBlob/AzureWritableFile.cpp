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

#include <Storages/AzureBlob/AzureWritableFile.h>

#include <Common/Exception.h>
#include <Storages/AzureBlob/AzureBlobClient.h>
#include <Storages/AzureBlob/AzureClientFactory.h>
#include <common/logger_useful.h>

#include <fmt/format.h>

#include <string_view>

namespace DB::ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace DB::Azure
{
namespace
{
String base64Encode(std::string_view input)
{
    static constexpr char encode_table[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    String output;
    output.reserve(((input.size() + 2) / 3) * 4);

    size_t i = 0;
    while (i + 3 <= input.size())
    {
        const auto a = static_cast<unsigned char>(input[i++]);
        const auto b = static_cast<unsigned char>(input[i++]);
        const auto c = static_cast<unsigned char>(input[i++]);
        output.push_back(encode_table[(a >> 2) & 0x3F]);
        output.push_back(encode_table[((a & 0x03) << 4) | ((b >> 4) & 0x0F)]);
        output.push_back(encode_table[((b & 0x0F) << 2) | ((c >> 6) & 0x03)]);
        output.push_back(encode_table[c & 0x3F]);
    }

    if (i < input.size())
    {
        const auto a = static_cast<unsigned char>(input[i++]);
        output.push_back(encode_table[(a >> 2) & 0x3F]);
        if (i < input.size())
        {
            const auto b = static_cast<unsigned char>(input[i]);
            output.push_back(encode_table[((a & 0x03) << 4) | ((b >> 4) & 0x0F)]);
            output.push_back(encode_table[(b & 0x0F) << 2]);
            output.push_back('=');
        }
        else
        {
            output.push_back(encode_table[(a & 0x03) << 4]);
            output.push_back('=');
            output.push_back('=');
        }
    }

    return output;
}
}

String AzureWritableFile::normalizeKey(std::string_view key)
{
    if (!key.empty() && key.front() == '/')
        key.remove_prefix(1);
    return String(key);
}

std::shared_ptr<AzureWritableFile> AzureWritableFile::create(const String & remote_fname_)
{
    return std::make_shared<AzureWritableFile>(
        ClientFactory::instance().sharedClient(),
        remote_fname_,
        WriteSettings{});
}

AzureWritableFile::AzureWritableFile(
    std::shared_ptr<AzureBlobClient> client_ptr_,
    const String & remote_fname_,
    const WriteSettings & write_settings_)
    : client_ptr(std::move(client_ptr_))
    , remote_fname(normalizeKey(remote_fname_))
    , write_settings(write_settings_)
    , log(Logger::get("AzureWritableFile"))
{
    RUNTIME_CHECK(client_ptr != nullptr);
    allocateBuffer();
}

void AzureWritableFile::allocateBuffer()
{
    temporary_buffer.clear();
    last_part_size = 0;
}

String AzureWritableFile::buildBlockId(size_t part_number)
{
    const String raw = fmt::format("tiflash-block-{:08}", part_number);
    return base64Encode(raw);
}

void AzureWritableFile::writeBlock()
{
    if (temporary_buffer.empty())
    {
        LOG_DEBUG(log, "Skipping writing block. Buffer is empty.");
        return;
    }

    ++part_number;
    const auto block_id = buildBlockId(part_number);
    client_ptr->putBlock(remote_fname, block_id, temporary_buffer);
    block_ids.push_back(block_id);
}

void AzureWritableFile::finalize()
{
    if (!use_block_upload)
        return;

    if (block_ids.empty())
    {
        if (total_write_bytes == 0)
        {
            client_ptr->putEmpty(remote_fname);
            return;
        }
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Failed to complete Azure block upload. No blocks have uploaded: key={}",
            remote_fname);
    }

    client_ptr->putBlockList(remote_fname, block_ids);
}

ssize_t AzureWritableFile::write(char * buf, size_t size)
{
    if (size == 0)
        return 0;
    if (isClosed())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "AzureWritableFile is closed: key={}", remote_fname);
    if (is_finalized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "AzureWritableFile already fsync-ed: key={}", remote_fname);

    temporary_buffer.append(buf, size);
    last_part_size += size;
    total_write_bytes += size;

    if (!use_block_upload && last_part_size > write_settings.max_single_part_upload_size)
    {
        use_block_upload = true;
    }

    if (use_block_upload && last_part_size > write_settings.upload_part_size)
    {
        writeBlock();
        allocateBuffer();
    }

    return size;
}

int AzureWritableFile::fsync()
{
    if (isClosed())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "AzureWritableFile is closed: key={}", remote_fname);
    if (is_finalized)
        return 0;

    if (!use_block_upload)
    {
        if (temporary_buffer.empty())
            client_ptr->putEmpty(remote_fname);
        else
            client_ptr->putSmallBlob(remote_fname, temporary_buffer);
    }
    else
    {
        writeBlock();
        finalize();
    }

    is_finalized = true;
    return 0;
}

std::string AzureWritableFile::getFileName() const
{
    return fmt::format("{}/{}", client_ptr->getConfig().container, remote_fname);
}

}
