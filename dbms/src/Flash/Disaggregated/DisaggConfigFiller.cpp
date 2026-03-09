#include <Flash/Disaggregated/DisaggConfigFiller.h>

#include <Common/Exception.h>

namespace DB::ErrorCodes
{
extern const int INVALID_CONFIG_PARAMETER;
}

namespace DB
{

void fillGetDisaggConfigResponse(
    const TiFlashStorageConfig & storage_config,
    disaggregated::GetDisaggConfigResponse * response)
{
    response->Clear();

    if (storage_config.azure_config.isAzureEnabled())
    {
        response->set_remote_store_type(disaggregated::REMOTE_STORE_AZURE_BLOB);
        auto * azure = response->mutable_azure_config();
        azure->set_endpoint(storage_config.azure_config.endpoint);
        azure->set_container(storage_config.azure_config.container);
        azure->set_root(storage_config.azure_config.root);
        azure->set_auth(storage_config.azure_config.auth);
        azure->set_sas_token(storage_config.azure_config.sas_token);
        return;
    }

    if (storage_config.s3_config.isS3Enabled())
    {
        response->set_remote_store_type(disaggregated::REMOTE_STORE_S3);
        auto * s3 = response->mutable_s3_config();
        s3->set_endpoint(storage_config.s3_config.endpoint);
        s3->set_bucket(storage_config.s3_config.bucket);
        s3->set_root(storage_config.s3_config.root);
        return;
    }

    throw Exception(
        "No remote backend is enabled for GetDisaggConfig",
        ErrorCodes::INVALID_CONFIG_PARAMETER);
}

}
