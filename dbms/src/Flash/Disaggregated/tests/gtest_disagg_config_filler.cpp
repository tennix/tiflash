#include <Flash/Disaggregated/DisaggConfigFiller.h>

#include <Common/Exception.h>

#include <gtest/gtest.h>

namespace DB::tests
{

TEST(DisaggConfigFillerTest, FillS3)
{
    TiFlashStorageConfig storage_config;
    storage_config.s3_config.is_enabled = true;
    storage_config.s3_config.endpoint = "https://s3.test";
    storage_config.s3_config.bucket = "b";
    storage_config.s3_config.root = "r/";

    disaggregated::GetDisaggConfigResponse response;
    fillGetDisaggConfigResponse(storage_config, &response);

    ASSERT_EQ(response.remote_store_type(), disaggregated::REMOTE_STORE_S3);
    ASSERT_TRUE(response.has_s3_config());
    ASSERT_FALSE(response.has_azure_config());
    ASSERT_EQ(response.s3_config().endpoint(), "https://s3.test");
    ASSERT_EQ(response.s3_config().bucket(), "b");
    ASSERT_EQ(response.s3_config().root(), "r/");
}

TEST(DisaggConfigFillerTest, FillAzure)
{
    TiFlashStorageConfig storage_config;
    storage_config.azure_config.is_enabled = true;
    storage_config.azure_config.endpoint = "https://account.blob.core.windows.net";
    storage_config.azure_config.container = "container";
    storage_config.azure_config.root = "root/";
    storage_config.azure_config.auth = "managed_identity";
    storage_config.azure_config.sas_token = "";

    disaggregated::GetDisaggConfigResponse response;
    fillGetDisaggConfigResponse(storage_config, &response);

    ASSERT_EQ(response.remote_store_type(), disaggregated::REMOTE_STORE_AZURE_BLOB);
    ASSERT_FALSE(response.has_s3_config());
    ASSERT_TRUE(response.has_azure_config());
    ASSERT_EQ(response.azure_config().endpoint(), "https://account.blob.core.windows.net");
    ASSERT_EQ(response.azure_config().container(), "container");
    ASSERT_EQ(response.azure_config().root(), "root/");
    ASSERT_EQ(response.azure_config().auth(), "managed_identity");
    ASSERT_EQ(response.azure_config().sas_token(), "");
}

TEST(DisaggConfigFillerTest, RejectNoBackend)
{
    TiFlashStorageConfig storage_config;
    disaggregated::GetDisaggConfigResponse response;
    ASSERT_THROW(fillGetDisaggConfigResponse(storage_config, &response), DB::Exception);
}

}
