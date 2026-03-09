#include <Storages/Remote/S3RemoteObjectStore.h>

#include <Storages/S3/S3Common.h>

#include <aws/s3/model/GetObjectRequest.h>
#include <aws/s3/model/Object.h>

#include <iterator>
#include <string>

namespace DB
{

S3RemoteObjectStore::S3RemoteObjectStore()
    : client(S3::ClientFactory::instance().sharedTiFlashClient())
{}

S3RemoteObjectStore::S3RemoteObjectStore(std::shared_ptr<S3::TiFlashS3Client> client_)
    : client(std::move(client_))
{}

RemoteObjectInfo S3RemoteObjectStore::head(std::string_view key)
{
    auto object_info = S3::tryGetObjectInfo(*client, String(key));
    RemoteObjectInfo info;
    info.exist = object_info.exist;
    info.size = object_info.size;
    info.mtime = std::chrono::system_clock::time_point{std::chrono::milliseconds{object_info.last_modification_time.Millis()}};
    return info;
}

std::string S3RemoteObjectStore::getRange(std::string_view key, UInt64 offset, UInt64 size)
{
    if (size == 0)
        return {};

    Aws::S3::Model::GetObjectRequest req;
    client->setBucketAndKeyWithRoot(req, String(key));
    const auto end = offset + size - 1;
    req.SetRange("bytes=" + std::to_string(offset) + "-" + std::to_string(end));

    auto outcome = client->GetObject(req);
    if (!outcome.IsSuccess())
    {
        throw S3::fromS3Error(
            outcome.GetError(),
            "S3 GetObject(range) failed, bucket={} root={} key={} offset={} size={}",
            client->bucket(),
            client->root(),
            String(key),
            offset,
            size);
    }

    auto & body = outcome.GetResult().GetBody();
    return {std::istreambuf_iterator<char>(body), std::istreambuf_iterator<char>()};
}

void S3RemoteObjectStore::putFile(
    const String & local_path,
    std::string_view key,
    const EncryptionPath & encryption_path,
    const FileProviderPtr & file_provider)
{
    S3::uploadFile(*client, local_path, String(key), encryption_path, file_provider);
}

void S3RemoteObjectStore::getToFile(std::string_view key, const String & local_path)
{
    S3::downloadFile(*client, local_path, String(key));
}

void S3RemoteObjectStore::putEmpty(std::string_view key)
{
    S3::uploadEmptyFile(*client, String(key));
}

void S3RemoteObjectStore::remove(std::string_view key)
{
    S3::deleteObject(*client, String(key));
}

void S3RemoteObjectStore::listPrefix(std::string_view prefix, std::function<bool(std::string_view key)> on_key)
{
    S3::listPrefix(*client, String(prefix), [&](const Aws::S3::Model::Object & object) -> S3::PageResult {
        const auto & k = object.GetKey();
        const bool more = on_key(std::string_view{k.data(), k.size()});
        return S3::PageResult{.num_keys = 1, .more = more};
    });
}

}
