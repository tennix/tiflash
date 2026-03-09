#pragma once

#include <Storages/Remote/IRemoteObjectStore.h>

#include <memory>

namespace DB
{
namespace Azure
{
class AzureBlobClient;
}

class AzureRemoteObjectStore : public IRemoteObjectStore
{
public:
    AzureRemoteObjectStore();
    explicit AzureRemoteObjectStore(std::shared_ptr<Azure::AzureBlobClient> client_);

    RemoteObjectInfo head(std::string_view key) override;
    std::string getRange(std::string_view key, UInt64 offset, UInt64 size) override;

    void putFile(
        const String & local_path,
        std::string_view key,
        const EncryptionPath & encryption_path,
        const FileProviderPtr & file_provider) override;

    void getToFile(std::string_view key, const String & local_path) override;
    void putEmpty(std::string_view key) override;
    void remove(std::string_view key) override;
    void listPrefix(std::string_view prefix, std::function<bool(std::string_view key)> on_key) override;

private:
    std::shared_ptr<Azure::AzureBlobClient> client;
};

}
