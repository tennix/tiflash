
- If `gtests_dbms --gtest_filter='*AzureRandomAccessFile*'` runs `0 tests`, rerun CMake configure (e.g. `cmake --preset dev`) so the gtest source glob picks up newly added `gtest_*.cpp` files.

- The notepad entries referencing `storage.azure` and mutual exclusion with S3 are outdated in this worktree; current config key used is `storage.azure_blob` and `TiFlashStorageConfig` carries `azure_blob_config`.

- Resolved: this worktree now parses Azure Blob config from `storage.azure` into `TiFlashStorageConfig::azure_config`; `storage.azure_blob` is accepted as a deprecated alias.
