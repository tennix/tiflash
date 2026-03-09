#include <Storages/Remote/AzureRemoteObjectStore.h>

#include <Common/Exception.h>
#include <IO/BaseFile/PosixRandomAccessFile.h>
#include <IO/BaseFile/PosixWritableFile.h>
#include <IO/Buffer/ReadBufferFromRandomAccessFile.h>
#include <IO/Buffer/WriteBufferFromWritableFile.h>
#include <IO/FileProvider/EncryptionPath.h>
#include <IO/FileProvider/FileProvider.h>
#include <IO/copyData.h>
#include <Storages/AzureBlob/AzureBlobClient.h>
#include <Storages/AzureBlob/AzureClientFactory.h>
#include <Storages/AzureBlob/AzureWritableFile.h>

#include <algorithm>
#include <filesystem>

namespace DB::ErrorCodes
{
extern const int FILE_DOESNT_EXIST;
extern const int LOGICAL_ERROR;
}

namespace DB
{

AzureRemoteObjectStore::AzureRemoteObjectStore()
    : client(Azure::ClientFactory::instance().sharedClient())
{}

AzureRemoteObjectStore::AzureRemoteObjectStore(std::shared_ptr<Azure::AzureBlobClient> client_)
    : client(std::move(client_))
{}

RemoteObjectInfo AzureRemoteObjectStore::head(std::string_view key)
{
    const auto head_result = client->head(key);
    RemoteObjectInfo info;
    info.exist = head_result.exists;
    info.size = head_result.size;
    info.mtime = head_result.mtime;
    return info;
}

std::string AzureRemoteObjectStore::getRange(std::string_view key, UInt64 offset, UInt64 size)
{
    if (size == 0)
        return {};
    return client->getRange(key, offset, size);
}

void AzureRemoteObjectStore::putFile(
    const String & local_path,
    std::string_view key,
    const EncryptionPath & encryption_path,
    const FileProviderPtr & file_provider)
{
    const auto file_size = static_cast<UInt64>(std::filesystem::file_size(local_path));
    if (file_size == 0)
    {
        putEmpty(key);
        return;
    }

    RandomAccessFilePtr local_file;
    if (file_provider)
        local_file = file_provider->newRandomAccessFile(local_path, encryption_path);
    else
        local_file = PosixRandomAccessFile::create(local_path);

    static constexpr size_t max_read_buf_size = 1 * 1024 * 1024;
    auto read_buf = std::make_unique<ReadBufferFromRandomAccessFile>(
        local_file,
        std::min(static_cast<size_t>(file_size), max_read_buf_size));

    auto remote_file = std::make_shared<Azure::AzureWritableFile>(client, String(key), Azure::WriteSettings{});
    static constexpr size_t max_write_buf_size = 128 * 1024;
    WriteBufferFromWritableFile write_buf(
        remote_file,
        std::min(static_cast<size_t>(file_size), max_write_buf_size));

    copyData(*read_buf, write_buf);
    write_buf.sync();
}

void AzureRemoteObjectStore::getToFile(std::string_view key, const String & local_path)
{
    const auto head_result = client->head(key);
    if (!head_result.exists)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Azure blob does not exist: key={}", key);

    auto local_file = std::make_shared<PosixWritableFile>(local_path, true, O_CREAT | O_WRONLY, 0666);
    static constexpr size_t max_write_buf_size = 128 * 1024;
    WriteBufferFromWritableFile write_buf(local_file, max_write_buf_size);

    static constexpr UInt64 chunk_size = 1 * 1024 * 1024;
    UInt64 offset = 0;
    while (offset < static_cast<UInt64>(head_result.size))
    {
        const UInt64 remaining = static_cast<UInt64>(head_result.size) - offset;
        const UInt64 to_read = std::min(chunk_size, remaining);
        const auto data = client->getRange(key, offset, to_read);
        if (data.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Azure getRange returns empty: key={} offset={} size={}", key, offset, to_read);
        write_buf.write(data.data(), data.size());
        offset += data.size();
    }

    write_buf.sync();
}

void AzureRemoteObjectStore::putEmpty(std::string_view key)
{
    client->putEmpty(key);
}

void AzureRemoteObjectStore::remove(std::string_view key)
{
    client->remove(key);
}

void AzureRemoteObjectStore::listPrefix(std::string_view prefix, std::function<bool(std::string_view key)> on_key)
{
    const auto blobs = client->listPrefix(prefix);
    for (const auto & blob : blobs)
    {
        if (!on_key(blob.key))
            break;
    }
}

}
