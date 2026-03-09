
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

#include <Storages/Remote/RemotePath.h>

#include <gtest/gtest.h>

namespace DB
{
TEST(RemotePathTest, ParseS3AndAz)
{
    {
        auto res = parseRemotePath("s3://s2077/data/dat_1_1");
        ASSERT_TRUE(res.has_value());
        EXPECT_EQ(res->scheme, RemoteScheme::S3);
        EXPECT_EQ(res->key, "s2077/data/dat_1_1");
    }
    {
        auto res = parseRemotePath("az://s2077/data/dat_1_1");
        ASSERT_TRUE(res.has_value());
        EXPECT_EQ(res->scheme, RemoteScheme::AzureBlob);
        EXPECT_EQ(res->key, "s2077/data/dat_1_1");
    }
}
TEST(RemotePathTest, RejectsUnsupportedSchemes)
{
    EXPECT_FALSE(parseRemotePath("http://s2077/data/dat_1_1").has_value());
    EXPECT_FALSE(parseRemotePath("file://s2077/data/dat_1_1").has_value());
    EXPECT_FALSE(parseRemotePath("s3:/s2077/data/dat_1_1").has_value());
    EXPECT_FALSE(parseRemotePath("azblob://s2077/data/dat_1_1").has_value());
    EXPECT_FALSE(parseRemotePath("s3" ).has_value());
    EXPECT_FALSE(parseRemotePath("").has_value());

    EXPECT_FALSE(isRemotePath("http://s2077/data/dat_1_1"));
    EXPECT_FALSE(isRemotePath("file://s2077/data/dat_1_1"));
    EXPECT_FALSE(isRemotePath("s3:/s2077/data/dat_1_1"));
    EXPECT_FALSE(isRemotePath("azblob://s2077/data/dat_1_1"));
    EXPECT_FALSE(isRemotePath("s3"));
    EXPECT_FALSE(isRemotePath(""));
}

TEST(RemotePathTest, IsRemotePath)
{
    EXPECT_TRUE(isRemotePath("s3://"));
    EXPECT_TRUE(isRemotePath("s3://s2077/data/dat_1_1"));
    EXPECT_TRUE(isRemotePath("az://"));
    EXPECT_TRUE(isRemotePath("az://s2077/data/dat_1_1"));
}

TEST(RemotePathTest, ParseStripsExactlyOneLeadingSlash)
{
    {
        auto res = parseRemotePath("s3:///s2077/data/dat_1_1");
        ASSERT_TRUE(res.has_value());
        EXPECT_EQ(res->key, "s2077/data/dat_1_1");
    }
    {
        auto res = parseRemotePath("s3:////s2077/data/dat_1_1");
        ASSERT_TRUE(res.has_value());
        EXPECT_EQ(res->key, "/s2077/data/dat_1_1");
    }
}

TEST(RemotePathTest, ParsePreservesSpacesAndEmptyKey)
{
    {
        auto res = parseRemotePath("s3://");
        ASSERT_TRUE(res.has_value());
        EXPECT_EQ(res->key, "");
    }
    {
        auto res = parseRemotePath("az://a b/c d");
        ASSERT_TRUE(res.has_value());
        EXPECT_EQ(res->key, "a b/c d");
    }
}

TEST(RemotePathTest, FormatDoesNotCreateQuadrupleSlashes)
{
    EXPECT_EQ(formatRemotePath(RemoteScheme::S3, "s2077/data/dat_1_1"), "s3://s2077/data/dat_1_1");
    EXPECT_EQ(formatRemotePath(RemoteScheme::AzureBlob, "s2077/data/dat_1_1"), "az://s2077/data/dat_1_1");

    EXPECT_EQ(formatRemotePath(RemoteScheme::S3, "/s2077/data/dat_1_1"), "s3://s2077/data/dat_1_1");
    EXPECT_EQ(formatRemotePath(RemoteScheme::S3, "//s2077/data/dat_1_1"), "s3:///s2077/data/dat_1_1");
}

TEST(RemotePathTest, RoundTripCanonicalInputs)
{
    const char * inputs[] = {
        "s3://s2077/data/dat_1_1",
        "az://s2077/data/dat_1_1",
        "s3://",
        "az://",
        "s3://a b/c d",
        "az://a b/c d",
    };
    for (const auto * input : inputs)
    {
        auto res = parseRemotePath(input);
        ASSERT_TRUE(res.has_value()) << input;
        EXPECT_EQ(formatRemotePath(res->scheme, res->key), String(input)) << input;
    }
}

}
