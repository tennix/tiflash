# Task 7 - Scheme-Aware Remote Page Reader (s3:// + az://)

## TL;DR
> **Summary**: Refactor PageStorage V3 remote checkpoint reads to route through `FileProvider` + `RemotePath` so `CheckpointLocation::data_file_id` can be `az://...` or `s3://...` (and legacy no-scheme keeps working).
> **Deliverables**: scheme-aware `S3PageReader` read path; updated call sites; updated S3-based remote read tests; new hermetic test that exercises `az://` via the reader.
> **Effort**: Short
> **Parallel**: YES - 2 waves
> **Critical Path**: Reader refactor → call site updates → tests (S3 + hermetic Azure) → build

## Context
### Original Request
- Continue implementation of Azure Blob support by completing the next plan step: generalize PageStorage V3 remote reads so `az://` works alongside `s3://`.

### Interview Summary
- No additional user preferences required; repo already enforces mutual exclusivity between `storage.s3` and `storage.azure`.

### Metis Review (gaps addressed)
- Added explicit guardrails for legacy no-scheme behavior and for buffer reuse key normalization.
- Added a hermetic unit test to exercise `az://` through the same reader path (no external cloud dependency).

## Work Objectives
### Core Objective
Make PageStorage V3 remote checkpoint reads scheme-aware so persisted `CheckpointLocation::data_file_id` can be:
- `s3://<key>`
- `az://<key>`
- `<key>` (legacy; interpreted using enabled backend)

### Deliverables
- Updated `DB::PS::V3::S3PageReader` to open remote objects via `FileProvider::newRandomAccessFile()` using `formatRemotePath()`.
- Updated call sites:
  - `DB::PS::V3::CPWriteDataSourceBlobStore`
  - `DB::UniversalPageStorage`
- Updated existing S3-based remote read tests to continue passing.
- New hermetic gtest that validates `az://` remote reads through the reader (Mock HTTP server + `Azure::ClientFactory`).

### Definition of Done (verifiable)
- `cmake --build --preset unit-tests` succeeds.
- `cmake-build-debug/dbms/gtests_dbms --gtest_filter='UniPageStorageRemote*'` succeeds.
- `cmake-build-debug/dbms/gtests_dbms --gtest_filter='*AzureRandomAccessFile*:*RemotePageReader*'` succeeds (exact filter may vary based on final test name; include the new test).

### Must Have
- Preserve existing production guardrail: in non-gtest builds, remote checkpoint locations must be lock-file based (current `S3FilenameView::isLockFile()` requirement stays).
- Preserve “unknown `://` protocol rejected” semantics.
- Buffer reuse logic remains correct and stable.

### Must NOT Have (guardrails)
- Do NOT change remote lock manager behavior (still S3-specific).
- Do NOT introduce new remote schemes beyond `s3://` and `az://`.
- Do NOT make remote reads encrypted; remote object store files stay unencrypted.
- Do NOT weaken the non-gtest validation that rejects non-lock-file `data_file_id`.

## Verification Strategy
> ZERO HUMAN INTERVENTION — all verification is agent-executed.
- Test decision: tests-after (existing gtests)
- Evidence: append command outputs to `.sisyphus/evidence/task-7-remote-page-reader.txt`

## Execution Strategy
### Parallel Execution Waves

Wave 1 (core refactor + call sites)
- Task 1-3

Wave 2 (tests + verification)
- Task 4-6

### Dependency Matrix
- 1 blocks 2,3,4
- 2 blocks 5
- 3 blocks 5
- 4 blocks 6
- 5 blocks 6

## TODOs

- [ ] 1. Refactor `S3PageReader` to be scheme-aware and FileProvider-backed

  **What to do**:
  - Update `dbms/src/Storages/Page/V3/Universal/S3PageReader.h`:
    - Change comment to “remote checkpoint reader” (not S3-only).
    - Add `explicit S3PageReader(FileProviderPtr file_provider_)` constructor storing a `FileProviderPtr` member.
    - Rename API:
      - `readFromS3File(...)` → `readFromRemoteFile(...)`.
  - Update `dbms/src/Storages/Page/V3/Universal/S3PageReader.cpp`:
    - Introduce a canonical parse for `location.data_file_id`:
      1) `String raw = *location.data_file_id`.
      2) If `auto rp = DB::parseRemotePath(raw)` exists, set `scheme=rp->scheme`, `key=rp->key`.
      3) Else (legacy), first preserve the existing unknown-protocol rejection:
         - If `raw.find("://") != String::npos`, throw / `RUNTIME_CHECK_MSG(false, "Unsupported protocol in path {}", raw)`.
      4) Else (legacy), set `key=raw` and select scheme:
         - If `DB::Azure::ClientFactory::instance().isEnabled()` → `RemoteScheme::AzureBlob`
         - Else if `DB::S3::ClientFactory::instance().isEnabled()` → `RemoteScheme::S3`
         - Else throw `Exception` (bad config: asked to read remote but no backend enabled).
      5) For lock-file indirection: `S3::S3FilenameView::fromKey(key)` and compute `data_key`:
         - If lock file: `data_key = view.asDataFile().toFullKey()`
         - Else: `data_key = key`
    - Preserve production guardrail:
      - If NOT lock file and NOT `DBMS_PUBLIC_GTEST`: keep the current `RUNTIME_CHECK_MSG(false, ...)` behavior.
    - Open remote file via FileProvider:
      - `const String remote_path = DB::formatRemotePath(scheme, data_key)`
      - `const EncryptionPath ep("", "");` (encryption path is ignored for remote in FileProvider)
      - `auto file = file_provider->newRandomAccessFile(remote_path, ep);`
      - wrap with `ReadBufferFromRandomAccessFile(file, prefetch_size)`
    - Buffer reuse key rule (critical):
      - Compare `data_key` (scheme-less) to `file_buf->getInitialFileName()`.
      - Never compare against `remote_path` (scheme-qualified) because `getInitialFileName()` returns scheme-less keys for both S3 and Azure.
    - Keep existing ProfileEvents counters unchanged for now (do not rename metrics in this task).

  **Must NOT do**:
  - Do not directly construct `S3RandomAccessFile` or `AzureRandomAccessFile` here (FileProvider must own routing).
  - Do not change how `page.field_offsets` are produced.

  **Recommended Agent Profile**:
  - Category: `unspecified-high` — Reason: cross-file refactor + correctness-sensitive read path.
  - Skills: []
  - Omitted: [`playwright`] — no UI.

  **Parallelization**: Can Parallel: NO | Wave 1 | Blocks: 2,3,4 | Blocked By: none

  **References**:
  - Pattern: `dbms/src/Storages/Page/V3/Universal/S3PageReader.cpp:40` — current remote read + buffer reuse logic.
  - Pattern: `dbms/src/IO/FileProvider/FileProvider.cpp:37` — scheme routing via `parseRemotePath()` including `az://`.
  - API: `dbms/src/Storages/Remote/RemotePath.h` — `RemoteScheme`, `parseRemotePath`, `formatRemotePath`.
  - API: `dbms/src/Storages/S3/S3Filename.h` — `S3FilenameView::fromKey` and `isLockFile()`.

  **Acceptance Criteria**:
  - [ ] Compilation of `gtests_dbms` succeeds after this change (`cmake --build --preset unit-tests`).

  **QA Scenarios**:
  ```
  Scenario: Legacy no-scheme key with S3 enabled still works
    Tool: Bash
    Steps:
      1) Build unit tests: cmake --build --preset unit-tests
    Expected: build succeeds
    Evidence: .sisyphus/evidence/task-7-remote-page-reader.txt

  Scenario: Reject unknown protocol
    Tool: Bash
    Steps:
      1) Ensure code path still uses FileProvider rejection for unknown '://'
      2) (If a small unit test is added later) run it
    Expected: unknown schemes throw / RUNTIME_CHECK triggers
    Evidence: .sisyphus/evidence/task-7-remote-page-reader.txt
  ```

  **Commit**: YES | Message: `refactor(pagestorage): route remote checkpoint reads via FileProvider` | Files: `dbms/src/Storages/Page/V3/Universal/S3PageReader.h`, `dbms/src/Storages/Page/V3/Universal/S3PageReader.cpp`


- [ ] 2. Update `CPWriteDataSourceBlobStore` to call the renamed remote reader API and pass FileProvider

  **What to do**:
  - Update `dbms/src/Storages/Page/V3/CheckpointFile/CPWriteDataSource.h`:
    - Construct reader with file_provider: `remote_reader(std::make_unique<S3PageReader>(file_provider_))`.
    - Rename the reusable buffer member:
      - `current_s3file_buf` → `current_remote_file_buf`.
  - Update `dbms/src/Storages/Page/V3/CheckpointFile/CPWriteDataSource.cpp`:
    - Replace call `readFromS3File(...)` with `readFromRemoteFile(...)`.
    - Update assignment to `current_remote_file_buf`.
  - Add/keep a runtime check: `RUNTIME_CHECK(file_provider != nullptr)` before remote reads (so tests must pass a real one).

  **Must NOT do**:
  - Do not change local decryption logic (the `StorageType::Log` decryption branch stays identical).

  **Recommended Agent Profile**:
  - Category: `quick` — Reason: small mechanical updates once Task 1 landed.
  - Skills: []

  **Parallelization**: Can Parallel: YES | Wave 1 | Blocks: 5 | Blocked By: 1

  **References**:
  - Pattern: `dbms/src/Storages/Page/V3/CheckpointFile/CPWriteDataSource.cpp:22` — remote read branch.

  **Acceptance Criteria**:
  - [ ] `cmake --build --preset unit-tests` succeeds.

  **QA Scenarios**:
  ```
  Scenario: CPWriteDataSourceBlobStore still compiles and links
    Tool: Bash
    Steps:
      1) cmake --build --preset unit-tests
    Expected: build succeeds
    Evidence: .sisyphus/evidence/task-7-remote-page-reader.txt

  Scenario: Null FileProvider rejected (defensive)
    Tool: Bash
    Steps:
      1) Ensure updated tests no longer pass nullptr; no runtime failure occurs
    Expected: gtests pass
    Evidence: .sisyphus/evidence/task-7-remote-page-reader.txt
  ```

  **Commit**: YES | Message: `refactor(pagestorage): use scheme-aware remote reader in checkpoint writer` | Files: `dbms/src/Storages/Page/V3/CheckpointFile/CPWriteDataSource.h`, `dbms/src/Storages/Page/V3/CheckpointFile/CPWriteDataSource.cpp`


- [ ] 3. Update `UniversalPageStorage` to use renamed remote reader API and support Azure-enabled mode

  **What to do**:
  - Update `dbms/src/Storages/Page/V3/Universal/UniversalPageStorage.cpp`:
    - In `UniversalPageStorage::create(...)` create `remote_reader` if either backend is enabled:
      - `if (S3::ClientFactory::instance().isEnabled() || Azure::ClientFactory::instance().isEnabled())`.
      - Construct as `std::make_unique<PS::V3::S3PageReader>(file_provider)`.
      - Keep `remote_locks_local_mgr` initialization unchanged (still only when S3 enabled).
    - Replace `readFromS3File(...)` with `readFromRemoteFile(...)` in `read(...)`.
  - Update any header references if method name appears.

  **Must NOT do**:
  - Do not change the write-path lock enforcement; Azure lock manager is out of scope.

  **Recommended Agent Profile**:
  - Category: `quick` — Reason: small targeted edits.
  - Skills: []

  **Parallelization**: Can Parallel: YES | Wave 1 | Blocks: 6 | Blocked By: 1

  **References**:
  - Pattern: `dbms/src/Storages/Page/V3/Universal/UniversalPageStorage.cpp:47` — `create` and reader init.
  - Pattern: `dbms/src/Storages/Page/V3/Universal/UniversalPageStorage.cpp:132` — remote read path.
  - Backend exclusivity: `dbms/src/Server/StorageConfigParser.cpp:451` — rejects configuring both S3 and Azure.

  **Acceptance Criteria**:
  - [ ] `cmake --build --preset unit-tests` succeeds.

  **QA Scenarios**:
  ```
  Scenario: S3-based remote read tests still run
    Tool: Bash
    Steps:
      1) cmake-build-debug/dbms/gtests_dbms --gtest_filter='UniPageStorageRemote*'
    Expected: all selected tests pass
    Evidence: .sisyphus/evidence/task-7-remote-page-reader.txt

  Scenario: Azure-enabled create no longer leaves remote_reader null
    Tool: Bash
    Steps:
      1) Run new hermetic Azure reader test (added in Task 4)
    Expected: test passes
    Evidence: .sisyphus/evidence/task-7-remote-page-reader.txt
  ```

  **Commit**: YES | Message: `refactor(pagestorage): make remote reader scheme-aware in UPS` | Files: `dbms/src/Storages/Page/V3/Universal/UniversalPageStorage.cpp`


- [ ] 4. Fix/adjust existing S3 remote read tests for the FileProvider requirement

  **What to do**:
  - Update `dbms/src/Storages/Page/V3/Universal/tests/gtest_remote_read.cpp`:
    - In `OptimizedRemoteRead`, stop passing `nullptr` as `FileProviderPtr` to `CPWriteDataSourceBlobStore::create`.
      - Pass the fixture member `file_provider` instead.
    - If Task 2 renamed the member buffer (`current_remote_file_buf`), update the friend accessor:
      - `getReadBuffFromDataSource` returns that new member.
  - Ensure no other tests rely on the old member name.

  **Must NOT do**:
  - Do not convert this test suite to Azure; keep it S3-based.

  **Recommended Agent Profile**:
  - Category: `quick` — Reason: test-only updates.
  - Skills: []

  **Parallelization**: Can Parallel: YES | Wave 2 | Blocks: 6 | Blocked By: 2

  **References**:
  - Pattern: `dbms/src/Storages/Page/V3/Universal/tests/gtest_remote_read.cpp:999` — passing `nullptr` FileProvider currently.
  - Pattern: `dbms/src/Storages/Page/V3/Universal/tests/gtest_remote_read.cpp:111` — friend accessor for read buffer.

  **Acceptance Criteria**:
  - [ ] `cmake-build-debug/dbms/gtests_dbms --gtest_filter='UniPageStorageRemote*OptimizedRemoteRead*'` passes.

  **QA Scenarios**:
  ```
  Scenario: Buffer reuse assertions remain valid
    Tool: Bash
    Steps:
      1) cmake-build-debug/dbms/gtests_dbms --gtest_filter='UniPageStorageRemote*OptimizedRemoteRead*'
    Expected: test passes; reuse comparisons remain stable
    Evidence: .sisyphus/evidence/task-7-remote-page-reader.txt

  Scenario: No crashes due to null FileProvider
    Tool: Bash
    Steps:
      1) Run full UniPageStorageRemote test suite
    Expected: passes
    Evidence: .sisyphus/evidence/task-7-remote-page-reader.txt
  ```

  **Commit**: YES | Message: `test(pagestorage): pass FileProvider into remote checkpoint data source` | Files: `dbms/src/Storages/Page/V3/Universal/tests/gtest_remote_read.cpp`


- [ ] 5. Add hermetic gtest: `az://` remote read via `S3PageReader`

  **What to do**:
  - Add a new test file: `dbms/src/Storages/Page/V3/Universal/tests/gtest_remote_page_reader.cpp`.
  - Implement a minimal Mock Azure HTTP server by copying the `MockAzureServer` + `MockAzureState` pattern from:
    - `dbms/src/Storages/AzureBlob/tests/gtest_azure_random_access_file.cpp`
  - Initialize Azure backend for the test:
    - Build a `StorageAzureBlobConfig` pointing to the mock endpoint (same as existing azure tests), and call:
      - `Azure::ClientFactory::instance().init(cfg, /*mock=*/true)`
      - `Azure::ClientFactory::instance().enable(/*check_requirements=*/false, Logger::get())`
  - Create a `FileProvider` with `MockKeyManager(false)` (encryption off) and construct `S3PageReader(file_provider)`.
  - Create a `PageEntryV3` with `checkpoint_info` populated:
    - `CheckpointLocation{ .data_file_id = make_shared<String>("az://root/test_blob"), .offset_in_file = 0, .size_in_file = <N> }`
    - Ensure `is_local_data_reclaimed=true`.
    - For `DBMS_PUBLIC_GTEST`, non-lock-file should be allowed. The test must compile/run under gtest build settings.
  - Call `readFromRemoteFile({page_id, entry}, nullptr, /*prefetch=*/DBMS_DEFAULT_BUFFER_SIZE)` and assert returned page bytes match server blob content.

  **Must NOT do**:
  - Do not require Azurite or real Azure; use the in-process Poco HTTP server.

  **Recommended Agent Profile**:
  - Category: `unspecified-high` — Reason: new hermetic mock test with HTTP server + Azure client factory.
  - Skills: []

  **Parallelization**: Can Parallel: YES | Wave 2 | Blocks: 6 | Blocked By: 1,3

  **References**:
  - Test pattern: `dbms/src/Storages/AzureBlob/tests/gtest_azure_random_access_file.cpp` — mock server + factory init.
  - Reader API: `dbms/src/Storages/Page/V3/Universal/S3PageReader.h`
  - Remote scheme helpers: `dbms/src/Storages/Remote/RemotePath.h`

  **Acceptance Criteria**:
  - [ ] `cmake-build-debug/dbms/gtests_dbms --gtest_filter='*RemotePageReader*Azure*'` passes (use actual test name).

  **QA Scenarios**:
  ```
  Scenario: Read full blob via az:// data_file_id
    Tool: Bash
    Steps:
      1) cmake --build --preset unit-tests
      2) cmake-build-debug/dbms/gtests_dbms --gtest_filter='*RemotePageReader*'
    Expected: test passes; returned page data equals expected content
    Evidence: .sisyphus/evidence/task-7-remote-page-reader.txt

  Scenario: Range read correct offset/size
    Tool: Bash
    Steps:
      1) Extend test to read a non-zero offset and size
      2) Run the same gtest
    Expected: substring matches
    Evidence: .sisyphus/evidence/task-7-remote-page-reader.txt

  Scenario: Unknown scheme in data_file_id is rejected
    Tool: Bash
    Steps:
      1) In the same test file, set data_file_id to 'xx://bad' and call readFromRemoteFile
      2) Assert it throws (unsupported protocol)
      3) Run the gtest
    Expected: test passes; exception thrown as expected
    Evidence: .sisyphus/evidence/task-7-remote-page-reader.txt
  ```

  **Commit**: YES | Message: `test(pagestorage): add hermetic az:// remote page reader test` | Files: `dbms/src/Storages/Page/V3/Universal/tests/gtest_remote_page_reader.cpp`


- [ ] 6. Final verification + evidence capture

  **What to do**:
  - Append all outputs to `.sisyphus/evidence/task-7-remote-page-reader.txt`:
    - `cmake --build --preset unit-tests`
    - `cmake-build-debug/dbms/gtests_dbms --gtest_filter='UniPageStorageRemote*'`
    - `cmake-build-debug/dbms/gtests_dbms --gtest_filter='*RemotePageReader*'`

  **Recommended Agent Profile**:
  - Category: `quick` — Reason: command execution + evidence.
  - Skills: []

  **Parallelization**: Can Parallel: NO | Wave 2 | Blocks: none | Blocked By: 4,5

  **Acceptance Criteria**:
  - [ ] All commands succeed (exit code 0).
  - [ ] Evidence file contains appended outputs for each command.

  **QA Scenarios**:
  ```
  Scenario: Full regression sweep for touched area
    Tool: Bash
    Steps:
      1) cmake --build --preset unit-tests
      2) cmake-build-debug/dbms/gtests_dbms --gtest_filter='UniPageStorageRemote*'
      3) cmake-build-debug/dbms/gtests_dbms --gtest_filter='*RemotePageReader*'
    Expected: all pass
    Evidence: .sisyphus/evidence/task-7-remote-page-reader.txt
  ```

  **Commit**: NO


## Final Verification Wave (4 parallel agents, ALL must APPROVE)
- [ ] F1. Plan Compliance Audit — oracle
- [ ] F2. Code Quality Review — unspecified-high
- [ ] F3. Real Manual QA (unit-level) — unspecified-high
- [ ] F4. Scope Fidelity Check — deep

## Commit Strategy
- Prefer 1-3 commits aligned to tasks 1-5.
- No amend unless explicitly requested.

## Success Criteria
- `az://` paths are accepted and correctly routed for PageStorage V3 remote checkpoint reads via `FileProvider`.
- Existing S3-based remote read tests continue to pass.
- A hermetic unit test proves the `az://` reader path works without external dependencies.
