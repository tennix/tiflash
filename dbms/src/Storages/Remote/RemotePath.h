#pragma once

#include <Core/Types.h>

#include <optional>
#include <string_view>

namespace DB
{

enum class RemoteScheme
{
    S3,
    AzureBlob,
};

struct RemotePath
{
    RemoteScheme scheme;
    String key;
};

std::optional<RemotePath> parseRemotePath(std::string_view path);

String formatRemotePath(RemoteScheme scheme, std::string_view key);

bool isRemotePath(std::string_view path);

}
