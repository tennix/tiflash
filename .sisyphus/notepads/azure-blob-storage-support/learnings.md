- Azure Blob config is parsed in `dbms/src/Server/StorageConfigParser.cpp` via `TiFlashStorageConfig::parseSettings()` from the `storage.azure` section into `TiFlashStorageConfig::azure_config`.
- Mutual exclusion with S3 is enforced in `TiFlashStorageConfig::parseSettings()` by rejecting configs that define both `storage.s3` and `storage.azure` (throws `ErrorCodes::INVALID_CONFIG_PARAMETER`).
- `cmake --build --preset unit-tests` in this worktree repeatedly emits `ninja: warning: premature end of file; recovering` and did not finish within a 1-hour command window.
- `cmake-build-debug/dbms/gtests_dbms` is not present yet, so `--gtest_filter='*AzureBlobClient*'` cannot run until the unit-test build reaches that target.

- RemoteObjectStoreFactory now returns a real S3RemoteObjectStore singleton for RemoteScheme::S3.
- AzureBlob remains a placeholder throwing NOT_IMPLEMENTED, to be implemented in later tasks.

- Azure `AzureBlobClient::normalizedKey()` strips a leading `/`, so callers can pass either `"blob"` or `"/blob"`.
- `AzureRandomAccessFile` should prefetch blob size via `AzureBlobClient::head()` to bound `seek` and avoid issuing invalid range requests; for missing blobs prefer throwing `ErrorCodes::FILE_DOESNT_EXIST`.
- Adding a new `gtest_*.cpp` file may require rerunning CMake configure (e.g. `cmake --preset dev`) so the `file(GLOB_RECURSE ...)` list for `gtests_dbms` picks it up; otherwise the test binary can run with `0 tests` for that file.

- `FileProvider` remote routing should use `parseRemotePath()` from `dbms/src/Storages/Remote/RemotePath.h` (schemes: `s3://`, `az://`) instead of `S3FilenameView::fromKeyWithPrefix`.
- `AzureWritableFile` mirrors `S3WritableFile`: buffers writes; `fsync()` uploads (single PUT for small, PutBlock+PutBlockList for large) and is driven by injectable `DB::Azure::WriteSettings` thresholds for tests.
- To link Azure/Remote into dbms, `dbms/CMakeLists.txt` must explicitly add `src/Storages/Remote` and `src/Storages/AzureBlob` (the top-level `src/Storages` glob is not recursive).
- Azure Blob needs a `StorageAzureBlobConfig` in `dbms/src/Server/StorageConfigParser.h` (and implementations in `dbms/src/Server/StorageConfigParser.cpp`) for `AzureBlobClient`/`AzureClientFactory` compilation.

- `storage.azure.auth` defaults to `managed_identity`; allowed values are `managed_identity` and `sas`.
- When `storage.azure.auth = "sas"`, `StorageAzureBlobConfig::enable(check_requirements=true)` requires `storage.azure.sas_token`.
- `storage.azure.azure_api_version` defaults to `2025-01-05` if not configured.

- For DMFile remote switching, keep the S3 key layout scheme-free (`S3::S3Filename::...toFullKey()`), and only apply the remote scheme at the boundary via `formatRemotePath(RemoteScheme, key)`.
- In `gtest_dm_file.cpp`, writing a DMFile via `DMFileBlockOutputStream` for `switchToRemote` tests should use a non-zero `DMFileBlockOutputStream::BlockProperty::effective_num_rows` (all-zero block properties triggered a Poco `File not found` on `.tmp.dmf_*` during finalize).

- After adding new DeltaMerge sources under `dbms/src/Storages/DeltaMerge/Remote/DataStore/`, rerun `cmake --preset dev`; otherwise the new objects may be missing from `delta_merge` and cause link-time undefined symbols.

- `unit-tests` is a build preset (configure preset is `dev`); use `cmake --preset dev` before `cmake --build --preset unit-tests`.
