#pragma once

#include <Core/Types.h>

#include <chrono>

namespace DB
{

struct RemoteObjectInfo
{
    bool exist = false;
    Int64 size = 0;
    std::chrono::system_clock::time_point mtime;
};

}
