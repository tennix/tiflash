// Copyright 2023 PingCAP, Inc.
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

#include <Debug/TiFlashTestEnv.h>
#include <IO/FileProvider/EncryptionPath.h>
#include <Storages/Remote/S3RemoteObjectStore.h>
#include <Storages/S3/S3Common.h>

#include <gtest/gtest.h>

#include <ext/scope_guard.h>

#include <algorithm>
#include <fstream>
#include <vector>

namespace DB
{

TEST(S3RemoteObjectStoreTest, PutEmptyHeadExistsRemove)
{
    auto s3_client = S3::ClientFactory::instance().sharedTiFlashClient();
    ASSERT_TRUE(::DB::tests::TiFlashTestEnv::createBucketIfNotExist(*s3_client));
    ::DB::tests::TiFlashTestEnv::enableS3Config();
    SCOPE_EXIT({ ::DB::tests::TiFlashTestEnv::disableS3Config(); });

    S3RemoteObjectStore store;
    const String key = "/remote_object_store/empty";

    EXPECT_FALSE(store.exists(key));
    store.putEmpty(key);

    auto info = store.head(key);
    EXPECT_TRUE(info.exist);
    EXPECT_EQ(info.size, 0);
    EXPECT_TRUE(store.exists(key));

    store.remove(key);
    EXPECT_FALSE(store.exists(key));
}

TEST(S3RemoteObjectStoreTest, PutFileGetRangeGetToFileListPrefix)
{
    auto s3_client = S3::ClientFactory::instance().sharedTiFlashClient();
    ASSERT_TRUE(::DB::tests::TiFlashTestEnv::createBucketIfNotExist(*s3_client));
    ::DB::tests::TiFlashTestEnv::enableS3Config();
    SCOPE_EXIT({ ::DB::tests::TiFlashTestEnv::disableS3Config(); });

    const auto dir = ::DB::tests::TiFlashTestEnv::getTemporaryPath("S3RemoteObjectStoreTest");
    ::DB::tests::TiFlashTestEnv::tryRemovePath(dir, true);

    const String local_src = dir + "/src";
    const String local_dst = dir + "/dst";
    const String data = "abcdefghijklmnopqrstuvwxyz";
    {
        std::ofstream ofs(local_src, std::ios::binary | std::ios::trunc);
        ASSERT_TRUE(ofs.good());
        ofs << data;
    }

    S3RemoteObjectStore store;
    const String key = "/remote_object_store/file";
    FileProviderPtr file_provider;
    EncryptionPath encryption_path(local_src, "src");
    store.putFile(local_src, key, encryption_path, file_provider);

    EXPECT_EQ(store.getRange(key, 2, 5), data.substr(2, 5));
    store.getToFile(key, local_dst);
    {
        std::ifstream ifs(local_dst, std::ios::binary);
        ASSERT_TRUE(ifs.good());
        const String downloaded{std::istreambuf_iterator<char>(ifs), std::istreambuf_iterator<char>()};
        EXPECT_EQ(downloaded, data);
    }

    const String prefix = "/remote_object_store/prefix/";
    const String k1 = prefix + "a";
    const String k2 = prefix + "b";
    store.putEmpty(k1);
    store.putEmpty(k2);

    std::vector<String> listed;
    store.listPrefix(prefix, [&](std::string_view k) {
        listed.emplace_back(k);
        return true;
    });
    EXPECT_NE(std::find(listed.begin(), listed.end(), k1), listed.end());
    EXPECT_NE(std::find(listed.begin(), listed.end(), k2), listed.end());
}

}
