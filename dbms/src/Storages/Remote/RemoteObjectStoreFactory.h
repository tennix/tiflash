#pragma once

#include <Storages/Remote/IRemoteObjectStore.h>
#include <Storages/Remote/RemotePath.h>

#include <memory>

namespace DB
{

class RemoteObjectStoreFactory
{
public:
    static std::shared_ptr<IRemoteObjectStore> get(RemoteScheme scheme);
};

}
