#include <Storages/Remote/RemotePath.h>

namespace DB
{
namespace
{
constexpr std::string_view s3_prefix = "s3://";
constexpr std::string_view az_prefix = "az://";

std::string_view stripOneLeadingSlash(std::string_view s)
{
    if (!s.empty() && s.front() == '/')
        s.remove_prefix(1);
    return s;
}

String formatWithPrefix(std::string_view prefix, std::string_view key)
{
    key = stripOneLeadingSlash(key);
    String res(prefix);
    res.append(key.data(), key.size());
    return res;
}
}

std::optional<RemotePath> parseRemotePath(std::string_view path)
{
    if (path.starts_with(s3_prefix))
    {
        auto key = stripOneLeadingSlash(path.substr(s3_prefix.size()));
        return RemotePath{.scheme = RemoteScheme::S3, .key = String(key)};
    }
    if (path.starts_with(az_prefix))
    {
        auto key = stripOneLeadingSlash(path.substr(az_prefix.size()));
        return RemotePath{.scheme = RemoteScheme::AzureBlob, .key = String(key)};
    }
    return std::nullopt;
}

String formatRemotePath(RemoteScheme scheme, std::string_view key)
{
    switch (scheme)
    {
    case RemoteScheme::S3:
        return formatWithPrefix(s3_prefix, key);
    case RemoteScheme::AzureBlob:
        return formatWithPrefix(az_prefix, key);
    }
    __builtin_unreachable();
}

bool isRemotePath(std::string_view path)
{
    return path.starts_with(s3_prefix) || path.starts_with(az_prefix);
}

}
