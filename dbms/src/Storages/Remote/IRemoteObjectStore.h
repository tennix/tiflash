#pragma once

#include <Core/Types.h>
#include <IO/FileProvider/FileProvider_fwd.h>
#include <Storages/Remote/RemoteObjectInfo.h>

#include <functional>
#include <string>
#include <string_view>

namespace DB
{

struct EncryptionPath;

class IRemoteObjectStore
{
public:
    virtual ~IRemoteObjectStore() = default;

    virtual RemoteObjectInfo head(std::string_view key) = 0;

    virtual bool exists(std::string_view key) { return head(key).exist; }

    virtual std::string getRange(std::string_view key, UInt64 offset, UInt64 size) = 0;

    virtual void putFile(
        const String & local_path,
        std::string_view key,
        const EncryptionPath & encryption_path,
        const FileProviderPtr & file_provider)
        = 0;

    virtual void getToFile(std::string_view key, const String & local_path) = 0;

    virtual void putEmpty(std::string_view key) = 0;

    virtual void remove(std::string_view key) = 0;

    virtual void listPrefix(std::string_view prefix, std::function<bool(std::string_view key)> on_key) = 0;
};

}
