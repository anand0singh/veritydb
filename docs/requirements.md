# VerityDB Requirement Registry and Traceability Map

**Document ID:** FTTDB-REQ-01  
**Revision:** 3.0 (Phase 03 Baseline)  

This registry defines stable requirement identifiers across all 15 milestones. **Phases 01, 02, and 03** requirements are evaluated in their respective phase reports against actual execution evidence. **Future milestone requirements** (`DEFERRED`) are explicitly owned by Phases 04–15 and must never be reported as verified early.

---

## 1. Phase 01 Active Requirements (Regression Baseline)

| Req ID | Title | Origin | Safety Critical | Implementation | Verification Tests / Check |
|---|---|---|---|---|---|
| **P01-BUILD-01** | Module and package graph | P01 §12 | Yes | `go.mod`, all packages | `go list ./...`, `go list -m all` |
| **P01-BUILD-02** | Formatting and static checks | P01 §12 | Yes | All `.go` files | `gofmt -l .`, `go vet ./...` |
| **P01-BUILD-03** | Executable build and smoke checks | P01 §12 | Yes | `cmd/verityd`, `cmd/verityctl`, `cmd/veritycluster` | Build to temp dir + `TestCLISubprocessSupported` |
| **P01-BUILD-04** | Race and repeatability | P01 §12 | Yes | All packages | `go test -race -count=1 ./...`, `go test -count=3` |
| **P01-CFG-01** | Valid static membership | P01 §12 | Yes | `internal/config` | `TestConfigValidMembership` |
| **P01-CFG-02** | Wrong cluster cardinality | P01 §12 | Yes | `internal/config` | `TestConfigCardinalityAndUniqueness` |
| **P01-CFG-03** | Endpoint syntax and duplicates | P01 §12 | Yes | `internal/config` | `TestConfigEndpoints` |
| **P01-CFG-04** | Path normalization and side effects | P01 §12 | Yes | `internal/config` | `TestConfigPathsAndNoSideEffects` |
| **P01-CFG-05** | Timing and bounds | P01 §12 | Yes | `internal/config` | `TestConfigTimingAndBounds` |
| **P01-CFG-06** | Strict JSON grammar | P01 §12 | Yes | `internal/config` | `TestConfigStrictJSONGrammar` |
| **P01-CFG-07** | Limits consistency | P01 §12 | Yes | `internal/config` | `TestConfigLimitsConsistency` |
| **P01-CFG-08** | Input size and missing files | P01 §12 | Yes | `internal/config` | `TestConfigFileErrorsAndSizeLimit` |
| **P01-MOD-01** | Opaque byte keys and values | P01 §12 | Yes | `internal/model` | `TestOpaqueKeysAndValues` |
| **P01-MOD-02** | Integer canonical representation | P01 §12 | Yes | `internal/model` | `TestInt64CanonicalEncoding` |
| **P01-MOD-03** | Checked addition | P01 §12 | Yes | `internal/model` | `TestCheckedAddInt64AgainstBigInt` |
| **P01-MOD-04** | Identity and sequence | P01 §12 | Yes | `internal/model` | `TestClientIDAndSequence` |
| **P01-MOD-05** | Version domain | P01 §12 | Yes | `internal/model` | `TestVersionLogIndexAndTerm` |
| **P01-CMD-01** | Valid transaction shapes | P01 §12 | Yes | `internal/model` | `TestValidTransactionShapes` |
| **P01-CMD-02** | Assertions and active fields | P01 §12 | Yes | `internal/model` | `TestAssertionsAndActiveFields` |
| **P01-CMD-03** | Repeated mutation keys | P01 §12 | Yes | `internal/model` | `TestRepeatedMutationKeysRejected` |
| **P01-CMD-04** | Count and size ceilings | P01 §12 | Yes | `internal/model` | `TestCommandCountAndSizeCeilings` |
| **P01-CMD-05** | Internal versus user records | P01 §12 | Yes | `internal/model` | `TestInternalVsUserRecords` |
| **P01-CODEC-01** | Independent golden encoding | P01 §12 | Yes | `internal/model` | `TestIndependentGoldenFixtures` |
| **P01-CODEC-02** | Semantic round trip | P01 §12 | Yes | `internal/model` | `TestSemanticRoundTrip` |
| **P01-CODEC-03** | Byte round trip | P01 §12 | Yes | `internal/model` | `TestCanonicalByteRoundTrip` |
| **P01-CODEC-04** | Truncated and malicious length fields | P01 §12 | Yes | `internal/model` | `TestTruncatedAndMaliciousLengths` |
| **P01-CODEC-05** | Unknown versions and tags | P01 §12 | Yes | `internal/model` | `TestUnknownVersionsAndTags` |
| **P01-CODEC-06** | Fingerprint domain | P01 §12 | Yes | `internal/model` | `TestFingerprintDomain` |
| **P01-CODEC-07** | Mutable slice ownership | P01 §12 | Yes | `internal/model` | `TestMutableSliceOwnership` |
| **P01-CODEC-08** | Decoder fuzz smoke | P01 §12 | Yes | `internal/model` | `FuzzDecodeCommand` |
| **P01-ERR-01** | Error classification | P01 §12 | Yes | `internal/model`, `pkg/protocol` | `TestErrorClassificationAndWrapping` |
| **P01-CLI-01** | Accurate capability disclosure | P01 §12 | Yes | `cmd/*` | `TestCLISubprocessSupported` |
| **P01-CLI-02** | Unsupported operations | P01 §12 | Yes | `cmd/*` | `TestCLISubprocessUnsupported` |
| **P01-FIX-01** | Deterministic fixture isolation | P01 §12 | Yes | `internal/testkit` | `TestDeterministicGeneratorIsolation` |
| **P01-SPEC-01** | Atomicity reference example | P01 §12 | Yes | `internal/testkit` | `TestTransferSpecOracle` |
| **P01-SPEC-02** | Proof and requirement review | P01 §12 | Yes | `docs/` | `TestRequirementsRegistryConsistency` |
| **P01-GATE-01** | Evidence completeness | P01 §12 | Yes | `scripts/verify_phase_01.go` | `scripts/verify_phase_01.go` |

---

## 2. Phase 02 Active Requirements & Invariants

### Phase 02 Safety Invariants (`P02-I01`..`P02-I15`)

| Req ID | Statement | Owner | Verification Tests |
|---|---|---|---|
| **P02-I01** | Unique exclusive OS ownership of local data directory | `internal/storage/journal` | `TestSameProcessLockExclusion`, `TestCrossProcessLockExclusion`, `TestCrashReleasesLockWithoutDeleting`, `TestPathSafetyAndSymlinkPolicy` |
| **P02-I02** | Header identity, format, and limits validated before record admission | `internal/storage` | `TestBadOrIncompatibleFileHeader`, `TestPersistedLimitsAndExpectedIdentity` |
| **P02-I03** | Record length bounds and allocation safety before buffering | `internal/storage/journal` | `TestBoundsAndInvalidAdmission`, `TestDecoderOwnershipAndGiantLengths` |
| **P02-I04** | Contiguous strictly increasing journal indices starting at 1 | `internal/storage/journal` | `TestIndexContinuityAndArithmetic`, `TestBasicCRUDAndBoundarySemantics` |
| **P02-I05** | No acknowledged effect before append completion, `Sync()`, and publication | `internal/storage` | `TestSerializedConcurrentWriters`, `TestReadDuringBlockedSyncAndPublication`, `TestFailedSyncVolatileSuffixLost`, `TestLocalCrashKillAfterExternalAck` |
| **P02-I06** | Present map and applied index observed at one coherent boundary | `internal/storage` | `TestSerializedConcurrentWriters`, `TestReadDuringBlockedSyncAndPublication`, `TestConcurrentReadExportStatusAndWrites` |
| **P02-I07** | Replay of validated prefix matches independent primitive oracle | `internal/storage` | `TestRandomizedModelAndReopenEquivalence` |
| **P02-I08** | Acknowledged prefix not discarded by crash-tail recovery within fault model | `internal/storage` | `TestCleanReopenAfterAcknowledgedWrites`, `TestExhaustiveValidTailCutPoints`, `TestCompleteValidUnacknowledgedSuffix`, `TestLocalCrashKillAfterSyncBeforePublish`, `TestLocalCrashKillAfterPublishBeforeResp`, `TestLocalCrashKillAfterExternalAck` |
| **P02-I09** | Complete malformed/corrupt records and read I/O errors fail closed | `internal/storage/journal` | `TestReadIOErrorIsNotEOF`, `TestContradictoryShortTails`, `TestCompleteLastFrameCorruption`, `TestMiddleCorruptionNoResync` |
| **P02-I10** | Uncertain I/O failure poisons the instance without blind retry | `internal/storage` | `TestPositiveShortWritesAndZeroProgress`, `TestAppendErrorBeforeBytesAndMidFrame`, `TestFailedSyncVolatileSuffixLost`, `TestFailedSyncStableSuffixRetained` |
| **P02-I11** | Caller and reader buffers cannot mutate retained state | `internal/storage` | `TestMutableCallerAndReaderBuffers`, `TestDecoderOwnershipAndGiantLengths` |
| **P02-I12** | Local durable authority cannot be mistaken for distributed consensus | `cmd/verityctl`, `docs/` | `TestLocalCLICapabilitiesAndRegressions` |
| **P02-I13** | Read-only diagnostics (`VerifyLocal`, `ExportCurrent`) never mutate journal | `internal/storage` | `TestReadOnlyVerificationPurity`, `TestDeterministicExportAndOracle` |
| **P02-I14** | Explicit `CreateLocal` never overwrites an existing store | `internal/storage` | `TestFreshInitializationAndBarriers`, `TestMissingAndConflictingDirectoryLifecycle` |
| **P02-I15** | Deferred features remain explicitly unsupported despite codec support | `cmd/verityctl` | `TestLocalCLICapabilitiesAndRegressions` |

### Phase 02 Functional & Verification Catalog

| Req ID | Title | Verification Tests / Command |
|---|---|---|
| **STOR-01** | Persistent single-node command journal with CRC32C framing & torn-tail safety | `TestLocalCrashKillAfterExternalAck`, `TestExhaustiveValidTailCutPoints` |
| **P02-FMT-01** | File header golden bytes | `TestFileHeaderGoldenBytes` |
| **P02-FMT-02** | Primitive frame golden bytes | `TestPrimitiveFrameGoldenBytes` |
| **P02-FMT-03** | Bad or incompatible file header | `TestBadOrIncompatibleFileHeader` |
| **P02-FMT-04** | Persisted limits and expected identity | `TestPersistedLimitsAndExpectedIdentity` |
| **P02-FMT-05** | Invalid record header with complete bytes | `TestInvalidRecordHeaderComplete` |
| **P02-FMT-06** | Canonical payload and trailer rejection | `TestCanonicalPayloadAndTrailerRejection` |
| **P02-FMT-07** | Index continuity and arithmetic | `TestIndexContinuityAndArithmetic` |
| **P02-FMT-08** | Decoder ownership, resource bounds and fuzzing | `TestDecoderOwnershipAndGiantLengths`, `FuzzDecodeFrame`, `FuzzFramePrefix` |
| **P02-OWN-01** | Fresh initialization and exact barriers | `TestFreshInitializationAndBarriers` |
| **P02-OWN-02** | Missing directory/journal and conflicting create | `TestMissingAndConflictingDirectoryLifecycle` |
| **P02-OWN-03** | Same-process and cross-process lock exclusion | `TestSameProcessLockExclusion`, `TestCrossProcessLockExclusion` |
| **P02-OWN-04** | Crash releases lock without deleting it | `TestCrashReleasesLockWithoutDeleting` |
| **P02-OWN-05** | Path safety and regular files | `TestPathSafetyAndSymlinkPolicy` |
| **P02-OWN-06** | Initialization failure before install | `TestInitializationFailureBeforeInstall` |
| **P02-OWN-07** | Initialization interruption at install and directory sync | `TestInitializationFailureAtInstallAndDirSync` |
| **P02-OWN-08** | Lifecycle cleanup and close semantics | `TestLifecycleCleanupAndCloseSemantics` |
| **P02-KV-01** | Basic CRUD and boundary semantics | `TestBasicCRUDAndBoundarySemantics` |
| **P02-KV-02** | Empty and binary values | `TestEmptyAndBinaryValues` |
| **P02-KV-03** | Bounds and invalid admission | `TestBoundsAndInvalidAdmission` |
| **P02-KV-04** | Mutable caller and reader buffers | `TestMutableCallerAndReaderBuffers` |
| **P02-KV-05** | Same-value put and absent delete | `TestSameValuePutAndAbsentDelete` |
| **P02-KV-06** | Deterministic export and independent state oracle | `TestDeterministicExportAndOracle` |
| **P02-KV-07** | Randomized model and reopen equivalence | `TestRandomizedModelAndReopenEquivalence` |
| **P02-CON-01** | Serialized concurrent writers | `TestSerializedConcurrentWriters` |
| **P02-CON-02** | Read during blocked sync and publication | `TestReadDuringBlockedSyncAndPublication` |
| **P02-CON-03** | Concurrent read, export, status and writes | `TestConcurrentReadExportStatusAndWrites` |
| **P02-IO-01** | Positive short writes and zero progress | `TestPositiveShortWritesAndZeroProgress` |
| **P02-IO-02** | Append error before bytes and mid-frame | `TestAppendErrorBeforeBytesAndMidFrame` |
| **P02-IO-03** | Failed sync with volatile suffix lost | `TestFailedSyncVolatileSuffixLost` |
| **P02-IO-04** | Failed sync with stable suffix retained | `TestFailedSyncStableSuffixRetained` |
| **P02-IO-05** | Truncate and repair sync errors | `TestTruncateAndRepairSyncErrors` |
| **P02-IO-06** | Read I/O error is not EOF | `TestReadIOErrorIsNotEOF` |
| **P02-IO-07** | Storage full, permission and sync propagation | `TestStorageFullPermissionAndSyncErrors` |
| **P02-REC-01** | Clean reopen after acknowledged writes | `TestCleanReopenAfterAcknowledgedWrites` |
| **P02-REC-02** | Exhaustive valid tail cut points | `TestExhaustiveValidTailCutPoints` |
| **P02-REC-03** | Contradictory short tails | `TestContradictoryShortTails` |
| **P02-REC-04** | Complete last-frame corruption | `TestCompleteLastFrameCorruption` |
| **P02-REC-05** | Middle corruption and no resynchronization | `TestMiddleCorruptionNoResync` |
| **P02-REC-06** | Complete valid unacknowledged suffix | `TestCompleteValidUnacknowledgedSuffix` |
| **P02-REC-07** | Read-only verification purity | `TestReadOnlyVerificationPurity` |
| **P02-CRASH-01** | Kill before append | `TestLocalCrashKillBeforeAppend` |
| **P02-CRASH-02** | Kill mid-header | `TestLocalCrashKillMidHeader` |
| **P02-CRASH-03** | Kill mid-body or trailer | `TestLocalCrashKillMidBodyAndTrailer` |
| **P02-CRASH-04** | Kill after complete write before sync | `TestLocalCrashKillAfterWriteBeforeSync` |
| **P02-CRASH-05** | Kill after sync before publication | `TestLocalCrashKillAfterSyncBeforePublish` |
| **P02-CRASH-06** | Kill after publication before response | `TestLocalCrashKillAfterPublishBeforeResp` |
| **P02-CRASH-07** | Kill after external acknowledgment | `TestLocalCrashKillAfterExternalAck` |
| **P02-CLI-01** | Real local workflow | `TestLocalCLIWorkflow` |
| **P02-CLI-02** | Invalid input and uncertain outcomes | `TestLocalCLIInvalidAndUncertain` |
| **P02-CLI-03** | Capability boundaries and regressions | `TestLocalCLICapabilitiesAndRegressions` |
| **P02-GATE-01** | Evidence and repeatability | `scripts/phase02/main.go` (`TestVerifyRunnerFailurePropagation`) |

---

## 3. Phase 03 Active Requirements & Invariants

### Phase 03 Safety Invariants (`P03-INV-01`..`P03-INV-16`)

| Req ID | Statement | Owner | Design / Proof Ref | Verification Tests |
|---|---|---|---|---|
| **MVCC-01** | Per-key version histories, tombstones, exact historical & multi-key reads | `internal/storage/mvcc`, `internal/storage` | `mvcc.md`, `ADR-022`..`026` | `TestReferenceWorkedHistory3_3`, `TestSeededHistoricalOracleExploration`, `TestMVCCCLIWorkflow` |
| **P03-INV-01** | Published applied index is exact end of contiguous valid local journal prefix; zero denotes initial empty state | `internal/storage/mvcc`, `internal/storage` | `mvcc.md` §7 | `TestMVCCEmptyRootAndZero`, `TestMVCCTransitionRejectsDiscontinuity` |
| **P03-INV-02** | Each history is strictly increasing in positive mutation version, bounded by root's applied index | `internal/storage/mvcc` | `mvcc.md` §2 | `TestMVCCOverwriteAndBoundarySearch`, `TestMVCCTransitionRejectsDiscontinuity` |
| **P03-INV-03** | Put always adds value version even if bytes equal; absent delete adds no record while advancing boundary | `internal/storage/mvcc` | `mvcc.md` §2, `ADR-022` | `TestMVCCSameValuePutCreatesVersion`, `TestMVCCAbsentDeleteBoundaryOnly` |
| **P03-INV-04** | Deleting present key adds tombstone; deleting or recreating cannot erase past records | `internal/storage/mvcc` | `mvcc.md` §2 | `TestMVCCDeleteRepeatedDeleteRecreate`, `TestReferenceWorkedHistory3_3` |
| **P03-INV-05** | Lookup selects latest record `<=` exact snapshot version; never-mutated, deleted, and empty are distinct | `internal/storage/mvcc` | `mvcc.md` §2, `ADR-024` | `TestMVCCEmptyZeroByteVsAbsent`, `TestMVCCBinaryKeysBoundsAndComparison` |
| **P03-INV-06** | All boundaries `0..applied` retained & readable; future request cannot return success | `internal/storage/mvcc`, `internal/storage` | `mvcc.md` §2, `ADR-024` | `TestMVCCFutureBoundaryAndMaxArithmetic`, `TestReferenceWorkedHistory3_3` |
| **P03-INV-07** | Every object reachable from a published root is immutable for its entire reachable lifetime | `internal/storage/mvcc` | `ADR-022` | `TestMVCCIndependentBranchesSpareCapacity`, `TestViewLatestCaptureRemainsPinned` |
| **P03-INV-08** | Caller-owned inputs and returned mutable buffers cannot change any published root or another response | `internal/storage`, `internal/storage/mvcc` | `ADR-022` | `TestViewCallerBufferOwnership`, `TestViewReturnedBufferOwnership` |
| **P03-INV-09** | Every view captures one complete root at one admission point; `GetMany` never reacquires a root per key | `internal/storage` | `local-storage.md` §4 | `TestNoMixedRootGetMany`, `TestViewHistoricalCaptureFromLaterRoot` |
| **P03-INV-10** | Root publication follows successful journal sync; acknowledgment follows root publication | `internal/storage` | `mvcc.md` §4, §7 | `TestPrivatePrepareInvisible`, `TestDurableNotPublishedBoundary`, `TestPublishedBeforeAckLinearizability` |
| **P03-INV-11** | Poisoned or closed store cannot admit new data ops; earlier acquired views remain independently readable | `internal/storage` | `ADR-023` | `TestViewClosedStoreLifetime`, `TestViewPoisonedStoreLifetime` |
| **P03-INV-12** | Clean and recovered instances represent equivalent full histories for the same complete valid prefix | `internal/storage` | `ADR-025`, `mvcc.md` §7 | `TestReplayFullHistoryEquivalence`, `TestGoldenPhase02JournalCompatibility` |
| **P03-INV-13** | Recovery repairs only Phase 02-authorized eligible incomplete tail; corruption never becomes shortened history | `internal/storage`, `journal` | `ADR-017`, `ADR-025` | `TestEligibleTailPreservesFullHistory`, `TestCorruptionAndIOErrorsFailClosedHistory` |
| **P03-INV-14** | Existing version-one primitive journals remain compatible; journal is sole local recovery authority | `internal/storage` | `local-journal.md`, `ADR-025` | `TestGoldenPhase02JournalCompatibility`, `TestExportNotRecoveryAuthority` |
| **P03-INV-15** | Canonical diagnostic streams are deterministic, version-bound, and cannot expose records beyond selected boundary | `internal/storage` | `ADR-026`, `mvcc.md` §6 | `TestHistoryExportGoldenAndEmpty`, `TestHistoricalExportOmitsFuture`, `TestPinnedExportDuringWrites` |
| **P03-INV-16** | Index arithmetic, decoding, response sizes, and diagnostic encoding are checked against bounds with zero wraparound | `internal/storage/mvcc`, `internal/storage` | `ADR-024`, `ADR-026` | `TestMVCCFutureBoundaryAndMaxArithmetic`, `TestViewWholeBatchValidationLimits`, `TestExportLimitsAndSinkFailures` |

### Phase 03 Functional & Verification Catalog (53 Cases)

| Req ID | Title | Verification Tests / Command |
|---|---|---|
| **P03-HIST-01** | Empty root and exact zero | `TestMVCCEmptyRootAndZero` |
| **P03-HIST-02** | Overwrite and boundary search | `TestMVCCOverwriteAndBoundarySearch` |
| **P03-HIST-03** | Same-value put creates a version | `TestMVCCSameValuePutCreatesVersion` |
| **P03-HIST-04** | Absent delete advances only boundary | `TestMVCCAbsentDeleteBoundaryOnly` |
| **P03-HIST-05** | Delete, repeated delete, and recreation | `TestMVCCDeleteRepeatedDeleteRecreate` |
| **P03-HIST-06** | Present empty versus absent versus one zero byte | `TestMVCCEmptyZeroByteVsAbsent` |
| **P03-HIST-07** | Binary keys, bounds and exact comparison | `TestMVCCBinaryKeysBoundsAndComparison` |
| **P03-HIST-08** | Future boundary and maximum arithmetic | `TestMVCCFutureBoundaryAndMaxArithmetic` |
| **P03-HIST-09** | Root transition rejects discontinuity | `TestMVCCTransitionRejectsDiscontinuity` |
| **P03-HIST-10** | Manually specified complete Section 3.3 reference history | `TestReferenceWorkedHistory3_3` |
| **P03-VIEW-01** | Latest capture remains pinned | `TestViewLatestCaptureRemainsPinned` |
| **P03-VIEW-02** | Historical capture from a later root | `TestViewHistoricalCaptureFromLaterRoot` |
| **P03-VIEW-03** | Caller buffer ownership | `TestViewCallerBufferOwnership` |
| **P03-VIEW-04** | Returned buffer ownership | `TestViewReturnedBufferOwnership` |
| **P03-VIEW-05** | Independent branches and spare capacity | `TestMVCCIndependentBranchesSpareCapacity` |
| **P03-VIEW-06** | Multi-key order, multiplicity and single version | `TestViewMultiKeyOrderDuplicatesSingleVersion` |
| **P03-VIEW-07** | Whole-batch validation and resource limits | `TestViewWholeBatchValidationLimits` |
| **P03-VIEW-08** | Closed store with retained view | `TestViewClosedStoreLifetime` |
| **P03-VIEW-09** | Poisoned store with retained view | `TestViewPoisonedStoreLifetime` |
| **P03-VIEW-10** | Shared view concurrent readers | `TestViewSharedConcurrentReaders` |
| **P03-CON-01** | Private preparation is invisible | `TestPrivatePrepareInvisible` |
| **P03-CON-02** | Blocked disk synchronization | `TestBlockedDiskSyncReadersProceed` |
| **P03-CON-03** | Durable but not yet published | `TestDurableNotPublishedBoundary` |
| **P03-CON-04** | Published before acknowledgment | `TestPublishedBeforeAckLinearizability` |
| **P03-CON-05** | No mixed-root GetMany | `TestNoMixedRootGetMany` |
| **P03-CON-06** | Concurrent writers and reference ordering | `TestConcurrentWritersReferenceOrdering` |
| **P03-CON-07** | Real-time precedence and close race | `TestRealtimePrecedenceAndCloseRace` |
| **P03-REC-01** | Phase 02 golden journal compatibility | `TestGoldenPhase02JournalCompatibility` |
| **P03-REC-02** | Full-history replay equivalence | `TestReplayFullHistoryEquivalence` |
| **P03-REC-03** | Replay buffer ownership and builder freeze | `TestReplayBufferOwnershipAndBuilderFreeze` |
| **P03-REC-04** | Eligible incomplete tail preserves all history | `TestEligibleTailPreservesFullHistory` |
| **P03-REC-05** | Corruption and read errors remain fatal | `TestCorruptionAndIOErrorsFailClosedHistory` |
| **P03-REC-06** | Failed sync with volatile suffix lost | `TestFailedSyncVolatileSuffixLostHistory` |
| **P03-REC-07** | Failed sync with complete suffix retained | `TestFailedSyncCompleteSuffixRetainedHistory` |
| **P03-REC-08** | Diagnostic export is not recovery authority | `TestExportNotRecoveryAuthority` |
| **P03-CRASH-01** | Kill before append (full history) | `TestMVCCCrashKillBeforeAppend` |
| **P03-CRASH-02** | Kill during header or payload/trailer (full history) | `TestMVCCCrashKillPartialHeaderPayloadTrailer` |
| **P03-CRASH-03** | Kill after complete write before sync (full history) | `TestMVCCCrashKillCompleteWriteBeforeSync` |
| **P03-CRASH-04** | Kill after sync before publication (full history) | `TestMVCCCrashKillAfterSyncBeforePublish` |
| **P03-CRASH-05** | Kill after publication before response (full history) | `TestMVCCCrashKillAfterPublishBeforeResp` |
| **P03-CRASH-06** | Kill immediately after acknowledgment (full history) | `TestMVCCCrashKillAfterExternalAck` |
| **P03-EXP-01** | Legacy current-image compatibility | `TestLegacyCurrentExportCompatibility` |
| **P03-EXP-02** | Full-history golden bytes and empty root | `TestHistoryExportGoldenAndEmpty` |
| **P03-EXP-03** | Historical export has no future records | `TestHistoricalExportOmitsFuture` |
| **P03-EXP-04** | Deterministic ordering and logical distinction | `TestExportOrderingAndLogicalDistinction` |
| **P03-EXP-05** | Pinned export during writes | `TestPinnedExportDuringWrites` |
| **P03-EXP-06** | Export size and sink failures | `TestExportLimitsAndSinkFailures` |
| **P03-CLI-01** | End-to-end historical workflow | `TestMVCCCLIWorkflow` |
| **P03-CLI-02** | Ordered multi-key output and invalid arguments | `TestMVCCCLIGetManyAndInvalidArgs` |
| **P03-CLI-03** | History export, verify and capability boundaries | `TestMVCCCLIExportVerifyAndCapabilities` |
| **P03-MODEL-01** | Seeded historical oracle exploration | `TestSeededHistoricalOracleExploration` |
| **P03-MODEL-02** | Mixed workload and race detector | `TestMixedConcurrentStressAndPrecedence` |
| **P03-GATE-01** | Regression, evidence and release review | `scripts/phase03/main.go` (`TestPhase03VerifyRunnerFailurePropagation`) |

---

## 4. Phase 04 Active Requirements & Invariants

### Phase 04 Safety Invariants (`P04-I01`..`P04-I18`)

| Req ID | Statement | Owner | Design / Proof Ref | Verification Tests |
|---|---|---|---|---|
| **TXN-01** | Atomic bounded multi-key transactions, assertions, checked mutations, single publication, explicit v1→v2 upgrade | `internal/transaction`, `internal/storage/mvcc`, `internal/storage`, `journal`, `cmd/verityctl` | `transactions.md`, `proof-obligations.md` §3, `ADR-027`..`032` | `TestPureAssertionsAndMutationSemantics`, `TestBuilderBatchAtomicityLookupAndFreeze`, `TestWorkedHistoryTransferNonDedupAndRawFrames`, `TestPhase04CLITransferAndRejectionWorkflow` |
| **P04-I01** | Structural failures produce no journal frame, user mutation or ordered boundary | `internal/model`, `internal/storage`, `cmd/verityctl` | `transactions.md` §3 | `TestStructuralAdmissionExtremaAndRootOrderEquivalence`, `TestMaxCommandCeilingAndInvalidAdmissions`, `TestVerityctlTxnStrictInputAndStdoutFailure` |
| **P04-I02** | Every admitted command evaluates all predicates against one preceding immutable state | `internal/transaction` | `transactions.md` §4 | `TestPureAssertionsAndMutationSemantics`, `TestPrecedenceAtomicityOverflowAndNoAliasing` |
| **P04-I03** | First failing assertion, then first failing mutation, is selected deterministically | `internal/transaction` | `transactions.md` §5, `ADR-027` | `TestPrecedenceAtomicityOverflowAndNoAliasing`, `TestStructuralAdmissionExtremaAndRootOrderEquivalence` |
| **P04-I04** | Mutations are distinct by exact key bytes; arithmetic is checked and canonical | `internal/model`, `internal/transaction` | `transactions.md` §3, `ADR-027` | `TestStructuralAdmissionExtremaAndRootOrderEquivalence`, `TestInt64CanonicalEncoding`, `TestCheckedAddInt64AgainstBigInt` |
| **P04-I05** | Any business rejection leaves every user history unchanged | `internal/transaction`, `internal/storage/mvcc`, `internal/storage` | `transactions.md` §5, `proof-obligations.md` §3 | `TestOverflowAtomicityTransfersAndExportIsolation`, `TestPrecedenceAtomicityOverflowAndNoAliasing`, `TestWorkedHistoryTransferNonDedupAndRawFrames` |
| **P04-I06** | All effective mutations of one successful transaction have the same next version | `internal/storage/mvcc`, `internal/storage` | `ADR-028` | `TestWorkedHistoryTransferNonDedupAndRawFrames`, `TestBuilderBatchAtomicityLookupAndFreeze` |
| **P04-I07** | Every complete admitted ordered frame, including a business rejection, advances boundary once | `internal/storage`, `internal/storage/mvcc` | `ADR-028`, `proof-obligations.md` §3 | `TestWorkedHistoryTransferNonDedupAndRawFrames`, `TestTxnSeededOracleAndLiveVsReplayEquivalence` |
| **P04-I08** | Each transaction is stored as one bounded full-command record (`VL02` `KindTxn`) | `internal/storage/journal`, `internal/storage` | `local-journal.md`, `ADR-029` | `TestV2TransactionFrameGoldensAndContinuity`, `TestWorkedHistoryTransferNonDedupAndRawFrames` |
| **P04-I09** | Terminal results are returned only after successful sync and atomic publication | `internal/storage` | `local-storage.md` §4 | `TestTxnConcurrencyReadersAcrossStagesAndPinnedViews`, `TestTxnCrashPostSyncAndRejectedMatrix` |
| **P04-I10** | Ambiguous append/sync error poisons controller and cannot authorize later writes | `internal/storage` | `local-storage.md`, `ADR-023` | `TestModeledFSUpgradeOutcomesAndTxnFailures`, `TestTxnWriteSerializationCancelCloseAndPoisoning` |
| **P04-I11** | Reader captures one immutable root and never sees a partial subset of txn effects | `internal/storage`, `internal/storage/mvcc` | `transactions.md` §7, `ADR-028` | `TestTxnConcurrencyReadersAcrossStagesAndPinnedViews`, `TestTxnConcurrencyCASAddsAndTransfers` |
| **P04-I12** | Pinned views and owned input/output bytes cannot be mutated through later operations | `internal/model`, `internal/storage` | `transactions.md` §7 | `TestMutableSliceOwnership`, `TestTxnConcurrencyReadersAcrossStagesAndPinnedViews`, `TestTxnWriteSerializationCancelCloseAndPoisoning` |
| **P04-I13** | Live and recovered execution of the same valid ordered prefix produce equivalent outcomes and histories | `internal/storage`, `internal/transaction` | `proof-obligations.md` §3 | `TestTxnSeededOracleAndLiveVsReplayEquivalence`, `TestTxnCrashPostSyncAndRejectedMatrix` |
| **P04-I14** | Complete corrupt, unsupported or contradictory journal data never silently truncated or skipped | `internal/storage/journal`, `internal/storage` | `local-journal.md`, `ADR-030` | `TestContradictoryTxnPartialTails`, `TestCompleteCorruptTxnFramesAndNonResync`, `TestV2FormatConfusionUnknownKindsAndFrozenV1Decoder` |
| **P04-I15** | Legacy compatibility and explicit upgrade preserve store identity, exact indexes, and all histories | `internal/storage/journal`, `internal/storage` | `local-journal.md`, `ADR-029`, `ADR-031` | `TestLegacyV1CompatibilityAndExplicitUpgrade`, `TestUpgradeUnsafeAndInvalidPreconditions`, `TestUpgradeCrashRecoveryMatrix` |
| **P04-I16** | Local primitive and transaction writers share one serial order and lifecycle discipline | `internal/storage` | `local-storage.md` | `TestTxnWriteSerializationCancelCloseAndPoisoning`, `TestTxnSeededOracleAndLiveVsReplayEquivalence` |
| **P04-I17** | Local APIs do not claim or introduce durable request dedup, consensus or cluster freshness | `internal/storage`, `cmd/verityctl`, `pkg/protocol` | `transactions.md` §1, `ADR-032` | `TestLocalCLICapabilitiesAndRegressions`, `TestPhase04CLINonDeduplicatedResubmission`, `TestWorkedHistoryTransferNonDedupAndRawFrames` |
| **P04-I18** | Canonical diagnostics are deterministic at each boundary and never act as recovery images | `internal/storage` | `local-storage.md`, `ADR-026` | `TestOverflowAtomicityTransfersAndExportIsolation`, `TestWorkedHistoryTransferNonDedupAndRawFrames`, `TestPhase04CLITransferAndRejectionWorkflow` |

### Phase 04 Functional & Verification Catalog (58 Cases)

| Req ID | Title | Verification Tests / Command |
|---|---|---|
| **P04-ADM-01** | Valid canonical admission and exact frame payload | `TestWorkedHistoryTransferNonDedupAndRawFrames`, `TestV2TransactionFrameGoldensAndContinuity` |
| **P04-ADM-02** | Empty command and assertion-only distinction | `TestPureAssertionsAndMutationSemantics`, `TestWorkedHistoryTransferNonDedupAndRawFrames` |
| **P04-ADM-03** | Duplicate mutation keys and byte equality | `TestStructuralAdmissionExtremaAndRootOrderEquivalence`, `TestRepeatedMutationKeysRejected` |
| **P04-ADM-04** | Unknown or inactive fields and system command prohibition | `TestUnknownVersionsAndTags`, `TestMaxCommandCeilingAndInvalidAdmissions`, `TestVerityctlTxnStrictInputAndStdoutFailure` |
| **P04-ADM-05** | Persisted semantic limits and allocation safety | `TestCommandCountAndSizeCeilings`, `TestMaxCommandCeilingAndInvalidAdmissions`, `TestStructuralAdmissionExtremaAndRootOrderEquivalence` |
| **P04-ADM-06** | Stable outcome shape, owned input and no local deduplication | `TestWorkedHistoryTransferNonDedupAndRawFrames`, `TestPrecedenceAtomicityOverflowAndNoAliasing`, `TestPhase04CLINonDeduplicatedResubmission` |
| **P04-ADM-07** | Version exhaustion and pre-admission overflow | `TestControllerOverflowAndCheckedArithmetic`, `TestMVCCFutureBoundaryAndMaxArithmetic` |
| **P04-SEM-01** | Existence and absence truth table | `TestPureAssertionsAndMutationSemantics` |
| **P04-SEM-02** | Opaque value equality and binary data | `TestPureAssertionsAndMutationSemantics` |
| **P04-SEM-03** | Last mutation version comparison | `TestPureAssertionsAndMutationSemantics` |
| **P04-SEM-04** | Signed integer predicate comparisons | `TestPureAssertionsAndMutationSemantics` |
| **P04-SEM-05** | Assertions see preceding state only | `TestPrecedenceAtomicityOverflowAndNoAliasing` |
| **P04-SEM-06** | First failing assertion selection | `TestPrecedenceAtomicityOverflowAndNoAliasing` |
| **P04-SEM-07** | Structural validation precedes logical evaluation | `TestStructuralAdmissionExtremaAndRootOrderEquivalence`, `TestWorkedHistoryTransferNonDedupAndRawFrames` |
| **P04-SEM-08** | State-dependent mutation failure ordering | `TestPrecedenceAtomicityOverflowAndNoAliasing` |
| **P04-MUT-01** | Successful mixed multi-key batch | `TestBuilderBatchAtomicityLookupAndFreeze`, `TestTxnSeededOracleAndLiveVsReplayEquivalence` |
| **P04-MUT-02** | Same-value put and zero addition are explicit writes | `TestPureAssertionsAndMutationSemantics`, `TestWorkedHistoryTransferNonDedupAndRawFrames` |
| **P04-MUT-03** | Delete, tombstones and recreation across batches | `TestPureAssertionsAndMutationSemantics`, `TestBuilderBatchAtomicityLookupAndFreeze` |
| **P04-MUT-04** | Missing and invalid-width integer targets | `TestPrecedenceAtomicityOverflowAndNoAliasing`, `TestOverflowAtomicityTransfersAndExportIsolation` |
| **P04-MUT-05** | Integer extrema and overflow oracle | `TestStructuralAdmissionExtremaAndRootOrderEquivalence`, `TestPrecedenceAtomicityOverflowAndNoAliasing`, `TestCheckedAddInt64AgainstBigInt` |
| **P04-MUT-06** | Rollback of private plans on last-operation failure | `TestPrecedenceAtomicityOverflowAndNoAliasing`, `TestOverflowAtomicityTransfersAndExportIsolation` |
| **P04-MUT-07** | Canonical local transfer and exact visibility | `TestWorkedHistoryTransferNonDedupAndRawFrames`, `TestPhase04CLITransferAndRejectionWorkflow` |
| **P04-MUT-08** | Insufficient funds, destination overflow and invalid transfer input | `TestOverflowAtomicityTransfersAndExportIsolation`, `TestWorkedHistoryTransferNonDedupAndRawFrames` |
| **P04-MUT-09** | Rejected and no-effect boundaries remain first-class | `TestWorkedHistoryTransferNonDedupAndRawFrames`, `TestTxnSeededOracleAndLiveVsReplayEquivalence` |
| **P04-CON-01** | Pinned snapshot remains unchanged after commit | `TestTxnConcurrencyReadersAcrossStagesAndPinnedViews` |
| **P04-CON-02** | Readers during prepare, append, sync and publish | `TestTxnConcurrencyReadersAcrossStagesAndPinnedViews` |
| **P04-CON-03** | Conditional conflict between competing writers | `TestTxnConcurrencyCASAddsAndTransfers` |
| **P04-CON-04** | Concurrent atomic adds and non-lost updates | `TestTxnConcurrencyCASAddsAndTransfers` |
| **P04-CON-05** | Concurrent transfers and conservation | `TestTxnConcurrencyCASAddsAndTransfers` |
| **P04-CON-06** | Primitive and transaction writers share the same order | `TestTxnWriteSerializationCancelCloseAndPoisoning` |
| **P04-CON-07** | Alias attacks and immutable history capacity | `TestTxnWriteSerializationCancelCloseAndPoisoning`, `TestMVCCIndependentBranchesSpareCapacity` |
| **P04-CON-08** | Health, close and cancellation ordering | `TestTxnWriteSerializationCancelCloseAndPoisoning` |
| **P04-FMT-01** | Independent v2 header and CRC fixture | `TestV2IndependentHeaderAndCRCFixture` |
| **P04-FMT-02** | Transaction frame goldens and index continuity | `TestV2TransactionFrameGoldensAndContinuity` |
| **P04-FMT-03** | Legacy compatibility without implicit upgrade | `TestLegacyV1CompatibilityAndExplicitUpgrade` |
| **P04-FMT-04** | Unknown kinds, format confusion and mixed prefix order | `TestV2FormatConfusionUnknownKindsAndFrozenV1Decoder` |
| **P04-FMT-05** | Exhaustive valid transaction-frame cut positions | `TestExhaustiveValidTxnFrameCutPoints` |
| **P04-FMT-06** | Contradictory incomplete tails are not repairable | `TestContradictoryTxnPartialTails` |
| **P04-FMT-07** | Complete corrupt records and unsupported canonical envelopes | `TestCompleteCorruptTxnFramesAndNonResync` |
| **P04-FMT-08** | Bounded scanner fuzzing and I/O distinction | `FuzzTxnPrefix`, `FuzzDecodeCommand`, `FuzzDecodeFrame`, `FuzzFramePrefix`, `TestCompleteCorruptTxnFramesAndNonResync` |
| **P04-FMT-09** | Large legal command and exact physical length ceiling | `TestMaxCommandCeilingAndInvalidAdmissions`, `TestV2IndependentHeaderAndCRCFixture` |
| **P04-REC-01** | Explicit successful v1-to-v2 upgrade | `TestLegacyV1CompatibilityAndExplicitUpgrade` |
| **P04-REC-02** | Upgrade rejects unsafe or unsupported inputs | `TestUpgradeUnsafeAndInvalidPreconditions` |
| **P04-REC-03** | Upgrade errors and interrupted replacement model | `TestModeledFSUpgradeOutcomesAndTxnFailures` |
| **P04-REC-04** | Actual process termination during upgrade | `TestUpgradeCrashRecoveryMatrix` |
| **P04-REC-05** | Live versus recovered mixed-prefix equivalence | `TestTxnSeededOracleAndLiveVsReplayEquivalence` |
| **P04-REC-06** | Append and synchronization failure poisoning | `TestModeledFSUpgradeOutcomesAndTxnFailures` |
| **P04-REC-07** | Real process termination before durable transaction | `TestTxnCrashPreSyncMatrix` |
| **P04-REC-08** | Real process termination after sync and publication | `TestTxnCrashPostSyncAndRejectedMatrix` |
| **P04-REC-09** | Repair failures and fatal post-sync invariant handling | `TestTxnPostSyncPublicationInvariantPoisonAndNoTruncate`, `TestTxnTailRepairTruncateAndSyncFailures` |
| **P04-INT-01** | Real CLI local transaction workflow | `TestPhase04CLITransferAndRejectionWorkflow` |
| **P04-INT-02** | Strict input and truthful capability disclosure | `TestVerityctlTxnStrictInputAndStdoutFailure`, `TestPhase04CLITransferAndRejectionWorkflow`, `TestLocalCLICapabilitiesAndRegressions` |
| **P04-INT-03** | Independent generated histories and replay oracle | `TestTxnSeededOracleAndLiveVsReplayEquivalence` |
| **P04-INT-04** | Regression, race and fuzz verification | `go test -count=1 ./...`, `FuzzTxnPrefix`, `FuzzDecodeCommand` |
| **P04-INT-05** | Resource profile and honest benchmark baseline | `internal/storage/txn_bench_test.go`, `go test -bench=BenchmarkTxn -benchmem ./internal/storage` |
| **P04-INT-06** | Canonical diagnostics and failed output sinks | `TestOverflowAtomicityTransfersAndExportIsolation`, `TestWorkedHistoryTransferNonDedupAndRawFrames` |
| **P04-INT-07** | Result delivery failure and explicit retry uncertainty | `TestVerityctlTxnStrictInputAndStdoutFailure`, `TestPhase04CLIV1UpgradeAndTxnWorkflow`, `TestPhase04CLINonDeduplicatedResubmission` |
| **P04-INT-08** | Final traceability and mandatory local acceptance gate | `scripts/phase04/main.go` (`TestPhase04VerifyRunnerFailurePropagation`), `TestRequirementsRegistryConsistency`, `TestPhase04CLITransferAndRejectionWorkflow` |

---

## 5. Master System Requirements (Deferred to Phases 05–15)

| Req ID | Guarantee Summary | Master Ref | Owning Phase | Status |
|---|---|---|---|---|
| **NET-01** | Bounded peer/client transport, cluster/member validation, fault simulator | §16 | Phase 05 | DEFERRED (Phase 05) |
| **RAFT-01** | Durable `(CurrentTerm, VotedFor)` persistence before vote/term ack | §11, §25 | Phase 06 | DEFERRED (Phase 06) |
| **RAFT-02** | Log matching & safe uncommitted suffix reconciliation | §11, §25 | Phase 06 | DEFERRED (Phase 06) |
| **RAFT-03** | Current-term majority commitment restriction & leadership no-op | §11, §25 | Phase 06 | DEFERRED (Phase 06) |
| **RSM-01** | Replicated applied-prefix ordering, proposal waiters, post-commit ack | §12, §25 | Phase 07 | DEFERRED (Phase 07) |
| **SESSION-01** | Replicated session table, original `OutcomeVersion` & result persistence | §8, §25 | Phase 08 | DEFERRED (Phase 08) |
| **READ-01** | Quorum-committed read barrier & linearizable strong reads | §13, §25 | Phase 09 | DEFERRED (Phase 09) |
| **SNAP-01** | Canonical recovery snapshot format & genesis-vs-snapshot replay equivalence | §14, §15, §25 | Phase 10 | DEFERRED (Phase 10) |
| **SNAP-02** | Durable staging, verification, & safe snapshot installation on followers | §14, §25 | Phase 10 | DEFERRED (Phase 10) |
| **COMPACT-01** | Atomic generation manifest & safe prefix compaction | §15, §25 | Phase 11 | DEFERRED (Phase 11) |
| **SDK-01** | Durable client SDK identity-preserving retry, leader discovery, CLI & Docker | §8, §16, §25 | Phase 12 | DEFERRED (Phase 12) |
| **OPS-01** | Distinct cluster directories, locks, telemetry, bounded queues, failpoints | §17, §18, §25 | Phase 12–13 | DEFERRED (Phase 12–13) |
| **TEST-01** | Post-acknowledgment leader kill + retry one-effect transfer acceptance | §21, §25 | Phase 14–15 | DEFERRED (Phase 14–15) |
| **TEST-02** | Independent write-resumption recovery measurement & 20-run campaign | §21, §25 | Phase 14–15 | DEFERRED (Phase 14–15) |
