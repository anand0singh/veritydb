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

## 4B. Phase 05 Transport Invariants & Verification Catalog (`FTTDB-P05-01`)

| Req ID | Guarantee / Test Case | Status / Tests |
|---|---|---|
| **P05-I01** | Only configured cluster and exact source/destination identities reach a peer handler | Verified (`TestP05CFG05ClusterMismatchAndUnknownSource`, `TestP05INT05CrossClusterAndMismatchedResponseProcess`) |
| **P05-I02** | Caller addresses only configured remote peer via fixed endpoint and route | Verified (`TestP05CFG04UnknownTargetAndSelfCallExclusion`, `TestP05CFG04HTTPDialerZeroOnSelfAndUnknown`, `TestP05CFG07RedirectAndProxyConfinement`) |
| **P05-I03** | Every accepted frame has exactly one supported versioned interpretation | Verified (`TestP05FRM01IndependentGoldenFrames`, `TestP05FRM02TruncationAndTrailingBytes`, `TestP05FRM03InvalidMagicDirectionStatusReserved`) |
| **P05-I04** | Every accepted nested payload satisfies method counts, widths, limits, checked arithmetic | Verified (`TestP05FRM04LengthArithmeticOverflow`, `TestP05FRM08CanonicalCommandBoundaryAndNoop`, `TestP05RPC08SnapshotChunkBoundariesAndDigest`) |
| **P05-I05** | Ordinary and snapshot frames cannot bypass independent byte ceilings | Verified (`TestP05FRM05WholeFrameBoundaries`, `TestP05FRM05HTTPSStreamingCapsAndAdmittedBytes`, `TestP05CFG06RouteAndSnapshotIsolation`) |
| **P05-I06** | Attempts unique within process token; zero and wrap forbidden | Verified (`TestP05LIF01UniqueAttemptIdentityAndExhaustion`, `TestP05INT01And02And03RealProcessLifecycleAndProbes`) |
| **P05-I07** | Only response matching all expected correlation fields is delivered as valid | Verified (`TestP05LIF02FullResponseCorrelationMatrix`, `TestP05INT05CrossClusterAndMismatchedResponseProcess`) |
| **P05-I08** | One admitted attempt has at most one local terminal completion | Verified (`TestP05LIF06CancellationRaceHTTP`, `TestP05LIF06SimulatorCancelOrderingVariants`, `TestP05SIM06DuplicateRequestDelivery`) |
| **P05-I09** | Retry, timeout or cancellation is not evidence of remote non-execution | Verified (`TestP05LIF04And05ParentDeadlineAndLostResponseUncertainty`, `TestP05SIM04ResponseLossAfterHandlerExecution`, `TestP05INT04RealDirectionalFaultAndStalledResponse`) |
| **P05-I10** | Accepted bytes and returned results cannot be altered through mutable buffers | Verified (`TestP05FRM07WireByteOwnershipAndAliasing`, `TestP05FRM07HTTPByteOwnershipAndConcurrentIsolation`) |
| **P05-I11** | Queues, bodies, connections and pending calls are bounded with distinct overload status | Verified (`TestP05LIF07SaturationControlReserveAndIsolation`, `TestP05INT09SaturationAndResourcePeaks`, `TestP05SIM11BoundedExhaustionAndOracleNegatives`) |
| **P05-I12** | Admitted cooperative work and owned resources cancel/drain under bounded shutdown | Verified (`TestP05LIF08ShutdownUnderLoadAndRepeatedClose`, `TestP05LIF09StartupRollbackAndUnexpectedListenerExit`, `TestP05INT06GracefulShutdownUnderLoadAndCleanup`) |
| **P05-I13** | Peer and client routes remain separate; no public caller injects internal consensus commands | Verified (`TestP05CFG06WrongListenerSeparation`, `TestP05INT07TruthfulClientAPIAndBuildGraphIsolation`) |
| **P05-I14** | No normal Phase 05 handler returns real vote, append, snapshot install, or commit success | Verified (`TestP05LIF10AndRPC10SlowMalformedAndNormalUnsupported`, `TestP05INT07TruthfulClientAPIAndBuildGraphIsolation`) |
| **P05-I15** | Transport messages cannot bypass Phase 04 local controller or mutate journal/root | Verified (`TestP05INT07TruthfulClientAPIAndBuildGraphIsolation`, `TestP05INT08Phase04LocalStatePreservation`) |
| **P05-I16** | Simulator traces deterministic for concrete schedule and record bounded causal events | Verified (`TestP05SIM01StableLogicalOrderingAndParallelDeterminism`, `TestP05SIM12GeneratedSeedCorpusAndSerializedReplay`) |
| **P05-I17** | Partition, delay, duplicate, drop, cancel and restart semantics independent and observable | Verified (`TestP05SIM03OutboundRequestDrop`, `TestP05SIM08And09PartitionsBidirectionalAndAsymmetric`, `TestP05SIM10StopRestartAndOldMessages`) |
| **P05-I18** | Operational errors never masquerade as Raft domain rejections or terminal business outcomes | Verified (`TestP05LIF02FullResponseCorrelationMatrix`, `TestP05RPC03VoteResponseCorrelation`, `TestP05RPC07AppendResponseAndConflictVariants`) |
| **P05-I19** | Runtime readiness accurately describes transport-only capability without quorum readiness | Verified (`TestP05INT07TruthfulClientAPIAndUnsupportedRoutes`, `TestP05INT07TruthfulClientAPIAndBuildGraphIsolation`, `TestVeritydCapabilitiesAndTransportStartupFailure`) |
| **P05-I20** | Evidence, documentation and test controls do not misrepresent security/durability/function | Verified (`TestP05INT07TruthfulClientAPIAndBuildGraphIsolation`, `TestPhase05VerifyRunnerFailurePropagation`, `TestRequirementsRegistryConsistency`) |
| **P05-CFG-01** | Valid three-member configuration and immutable resolution | Verified (`TestP05CFG01ValidMembershipAndImmutableResolution`) |
| **P05-CFG-02** | Invalid membership and identity boundaries | Verified (`TestP05CFG02InvalidMembershipAndCanonicalOrderFingerprint`) |
| **P05-CFG-03** | Endpoint syntax, collisions and route normalization | Verified (`TestP05CFG03EndpointSyntaxAndRouteNormalization`) |
| **P05-CFG-04** | Unknown target and self-call exclusion | Verified (`TestP05CFG04UnknownTargetAndSelfCallExclusion`, `TestP05CFG04HTTPDialerZeroOnSelfAndUnknown`) |
| **P05-CFG-05** | Cluster mismatch and unknown source | Verified (`TestP05CFG05ClusterMismatchAndUnknownSource`) |
| **P05-CFG-06** | Wrong destination and wrong listener | Verified (`TestP05CFG06RouteAndSnapshotIsolation`, `TestP05CFG06WrongListenerSeparation`) |
| **P05-CFG-07** | Redirect and environment proxy confinement | Verified (`TestP05CFG07RedirectAndProxyConfinement`) |
| **P05-CFG-08** | Limits, defaults, timing and overflow | Verified (`TestP05CFG08TransportLimitsDefaultsAndOverflow`) |
| **P05-FRM-01** | Independently generated canonical envelope golden | Verified (`TestP05FRM01IndependentGoldenFrames`) |
| **P05-FRM-02** | Prefix truncation and exact consumption | Verified (`TestP05FRM02TruncationAndTrailingBytes`) |
| **P05-FRM-03** | Unsupported magic, direction, status and reserved bits | Verified (`TestP05FRM03InvalidMagicDirectionStatusReserved`) |
| **P05-FRM-04** | Identity and nested length arithmetic | Verified (`TestP05FRM04LengthArithmeticOverflow`) |
| **P05-FRM-05** | Whole-frame boundaries and streaming caps | Verified (`TestP05FRM05WholeFrameBoundaries`, `TestP05FRM05HTTPSStreamingCapsAndAdmittedBytes`) |
| **P05-FRM-06** | Media type, content encoding and HTTP method | Verified (`TestP05FRM06HTTPMediaTypeEncodingMethod`) |
| **P05-FRM-07** | Byte ownership and returned buffer isolation | Verified (`TestP05FRM07WireByteOwnershipAndAliasing`, `TestP05FRM07HTTPByteOwnershipAndConcurrentIsolation`) |
| **P05-FRM-08** | Canonical command boundary and internal no-op | Verified (`TestP05FRM08CanonicalCommandBoundaryAndNoop`) |
| **P05-FRM-09** | Codec fuzzing and independently invalid fixtures | Verified (`FuzzDecodeEnvelope`, `FuzzDecodeMethod`, `FuzzValidateResponse`) |
| **P05-FRM-10** | Non-HTTP-independent wire compatibility | Verified (`TestP05FRM10WireRegistryAndRouteBounds`, `TestP05SIM02AndFRM10NoFaultSixProbesAndWireParity`) |
| **P05-RPC-01** | Probe challenge and exact response | Verified (`TestP05RPC01ProbeChallengeCodec`, `TestP05SIM02AndFRM10NoFaultSixProbesAndWireParity`) |
| **P05-RPC-02** | Vote request empty-log and extreme indexes | Verified (`TestP05RPC02VoteRequestBounds`) |
| **P05-RPC-03** | Vote response and higher-term preservation | Verified (`TestP05RPC03VoteResponseCorrelation`) |
| **P05-RPC-04** | Heartbeats and nonempty entry ordering | Verified (`TestP05RPC04AppendHeartbeatsAndOrdering`) |
| **P05-RPC-05** | Index overflow and commit-hint independence | Verified (`TestP05RPC05AppendOverflowAndCommitHint`) |
| **P05-RPC-06** | Batch size, count and maximum command | Verified (`TestP05RPC06AppendBatchSizingAndMaxCommand`) |
| **P05-RPC-07** | Append response and conflict variants | Verified (`TestP05RPC07AppendResponseAndConflictVariants`) |
| **P05-RPC-08** | Snapshot chunk boundaries and digest | Verified (`TestP05RPC08SnapshotChunkBoundariesAndDigest`) |
| **P05-RPC-09** | Snapshot route isolation and receipt correlation | Verified (`TestP05RPC09SnapshotRouteIsolationAndReceipts`, `TestP05CFG06RouteAndSnapshotIsolation`) |
| **P05-RPC-10** | All method schemas over real fixture HTTP | Verified (`TestP05RPC10ScriptedFixtureAllMethodsAndGates`, `TestP05LIF10AndRPC10SlowMalformedAndNormalUnsupported`, `TestP05INT01And02And03RealProcessLifecycleAndProbes`) |
| **P05-LIF-01** | Unique attempt identity and exhaustion | Verified (`TestP05LIF01UniqueAttemptIdentityAndExhaustion`, `TestP05INT01And02And03RealProcessLifecycleAndProbes`) |
| **P05-LIF-02** | Full response-correlation negative matrix | Verified (`TestP05LIF02FullResponseCorrelationMatrix`) |
| **P05-LIF-03** | Concurrent same-peer calls and out-of-order results | Verified (`TestP05LIF03ConcurrentOutOfOrderCompletion`) |
| **P05-LIF-04** | Parent deadline and bounded attempt budget | Verified (`TestP05LIF04And05ParentDeadlineAndLostResponseUncertainty`) |
| **P05-LIF-05** | Receiver processed request, sender lost response | Verified (`TestP05LIF04And05ParentDeadlineAndLostResponseUncertainty`, `TestFaultProxyConfinementAndSuppression`, `TestP05INT04RealDirectionalFaultAndStalledResponse`) |
| **P05-LIF-06** | Cancellation racing valid response | Verified (`TestP05LIF06CancellationRaceHTTP`, `TestP05LIF06SimulatorCancelOrderingVariants`) |
| **P05-LIF-07** | Saturation and per-peer isolation | Verified (`TestP05LIF07SaturationControlReserveAndIsolation`) |
| **P05-LIF-08** | Shutdown during active calls and repeated Close | Verified (`TestP05LIF08ShutdownUnderLoadAndRepeatedClose`, `TestP05INT06GracefulShutdownUnderLoadAndCleanup`) |
| **P05-LIF-09** | Startup rollback and unexpected listener exit | Verified (`TestP05LIF09StartupRollbackAndUnexpectedListenerExit`, `TestVeritydCapabilitiesAndTransportStartupFailure`) |
| **P05-LIF-10** | Slow and malformed network peers | Verified (`TestP05LIF10AndRPC10SlowMalformedAndNormalUnsupported`) |
| **P05-SIM-01** | Stable logical ordering and tie-break | Verified (`TestP05SIM01StableLogicalOrderingAndParallelDeterminism`) |
| **P05-SIM-02** | No-fault full directed exchange | Verified (`TestP05SIM02AndFRM10NoFaultSixProbesAndWireParity`) |
| **P05-SIM-03** | Outbound request drop | Verified (`TestP05SIM03OutboundRequestDrop`) |
| **P05-SIM-04** | Response loss after handler execution | Verified (`TestP05SIM04ResponseLossAfterHandlerExecution`) |
| **P05-SIM-05** | Delay and response reordering | Verified (`TestP05SIM05DelayReorderingAndExplicitHoldRelease`) |
| **P05-SIM-06** | Duplicate request delivery | Verified (`TestP05SIM06DuplicateRequestDelivery`) |
| **P05-SIM-07** | Duplicate response and stale token | Verified (`TestP05SIM07DuplicateResponseAndStaleToken`) |
| **P05-SIM-08** | Bidirectional partition and healing | Verified (`TestP05SIM08And09PartitionsBidirectionalAndAsymmetric`) |
| **P05-SIM-09** | Asymmetric partition | Verified (`TestP05SIM08And09PartitionsBidirectionalAndAsymmetric`) |
| **P05-SIM-10** | Endpoint stop, restart and old messages | Verified (`TestP05SIM10StopRestartAndOldMessages`) |
| **P05-SIM-11** | Bounded resource exhaustion and trace checker negatives | Verified (`TestP05SIM11BoundedExhaustionAndOracleNegatives`) |
| **P05-SIM-12** | Generated schedules and exact replay | Verified (`TestP05SIM12GeneratedSeedCorpusAndSerializedReplay`) |
| **P05-INT-01** | Three separate processes and all six directed probes | Verified (`TestP05INT01And02And03RealProcessLifecycleAndProbes`) |
| **P05-INT-02** | Missing member and actual abrupt termination | Verified (`TestP05INT01And02And03RealProcessLifecycleAndProbes`) |
| **P05-INT-03** | Restart stable identity and fresh attempt token | Verified (`TestP05INT01And02And03RealProcessLifecycleAndProbes`) |
| **P05-INT-04** | Real directional fault and stalled response | Verified (`TestP05INT04RealDirectionalFaultAndStalledResponse`, `TestFaultProxyConfinementAndSuppression`) |
| **P05-INT-05** | Cross-cluster endpoint and wrong response process | Verified (`TestP05INT05CrossClusterAndMismatchedResponseProcess`) |
| **P05-INT-06** | Real graceful shutdown under load | Verified (`TestP05INT06GracefulShutdownUnderLoadAndCleanup`) |
| **P05-INT-07** | Truthful client API and no fixture leakage | Verified (`TestP05INT07TruthfulClientAPIAndUnsupportedRoutes`, `TestP05INT07TruthfulClientAPIAndBuildGraphIsolation`) |
| **P05-INT-08** | Phase 04 local state and regression preservation | Verified (`TestP05INT08Phase04LocalStatePreservation`) |
| **P05-INT-09** | Resource and transport benchmark baseline | Verified (`TestP05INT09SaturationAndResourcePeaks`, `BenchmarkHTTPPeerTransport`) |
| **P05-INT-10** | Final acceptance, evidence and reproducibility | Verified (`scripts/phase05/main.go`, `TestPhase05VerifyRunnerFailurePropagation`, `TestRequirementsRegistryConsistency`) |

---

## 5. Master System Requirements (Deferred to Phases 05–15)

| Req ID | Guarantee Summary | Master Ref | Owning Phase | Status |
|---|---|---|---|---|
| **NET-01** | Bounded peer/client transport, cluster/member validation, fault simulator | §16 | Phase 05 | VERIFIED NON-RACE (`-race` BLOCKED on Windows) |
| **RAFT-01** | Durable `(CurrentTerm, VotedFor)` persistence before vote/term ack | §11, §25 | Phase 06 | VERIFIED NON-RACE (`-race`/POSIX BLOCKED on Windows) |
| **RAFT-02** | Log matching & safe uncommitted suffix reconciliation | §11, §25 | Phase 06 | VERIFIED NON-RACE (`-race`/POSIX BLOCKED on Windows) |
| **RAFT-03** | Current-term majority commitment restriction & leadership no-op | §11, §25 | Phase 06 | VERIFIED NON-RACE (`-race`/POSIX BLOCKED on Windows) |

---

## 4C. Phase 06 Raft Consensus Invariants & Verification Catalog (`FTTDB-P06-01`)

| Req ID | Guarantee / Test Case | Status / Tests |
|---|---|---|
| **P06-INV-01** | Three immutable configured voters and distinct majority quorum | Verified (`TestP06DUR01ExplicitGenesisAndIdentity`, `TestP06ELC01GenesisElectionAndDistinctGrants`, `TestP06CMT01SelfOnlyDurabilityIsNotQuorum`, `TestP06CMT03ExactQuorumArithmeticAndCurrentTermPredicate`) |
| **P06-INV-02** | Persistent term monotonicity without wraparound | Verified (`TestP06DUR04HardStateTransitionsAndIllegalVoteChanges`, `TestP06ELC11ExactlyOneLeadershipNoopAndExhaustion`, `TestP06INT10GeneratedFaultSchedulesAndReplay`) |
| **P06-INV-03** | At most one persisted vote per voter per term across restarts | Verified (`TestP06DUR04HardStateTransitionsAndIllegalVoteChanges`, `TestP06ELC03OneVotePerTermAndDuplicateGrants`, `TestP06ELC04PersistedVoteAfterProcessCrash`) |
| **P06-INV-04** | At most one historically elected leader per term | Verified (`TestP06ELC12GeneratedElectionSafety`, `TestP06INT10GeneratedFaultSchedulesAndReplay`) |
| **P06-INV-05** | Vote eligibility uses term-first lexicographical freshness | Verified (`TestP06ELC02VoteFreshnessMatrix`, `TestP06CMT10LeaderCompletenessThroughRepeatedElections`) |
| **P06-INV-06** | Valid higher-term evidence adopted durably before dependent work | Verified (`TestP06ELC08HigherTermFromRequestWithNoLogMatch`, `TestP06ELC09HigherTermFromLateCorrelatedResponse`) |
| **P06-INV-07** | Single owner for all protocol state mutations | Verified (`TestNodeLifecycleElectionProposeAndProbe`, `TestNodeSlowAndFailingConsumerIsolation`) |
| **P06-INV-08** | Contiguous canonical durable log with bounded nondecreasing terms | Verified (`TestP06DUR06OrdinaryAppendAndRestart`, `TestP06DUR11LogicalIndexTermAndCapacityArithmetic`) |
| **P06-INV-09** | Log matching property and contradiction detection | Verified (`TestP06APP06SameTermIndexWithDifferentBytes`, `TestP06INT10GeneratedFaultSchedulesAndReplay`) |
| **P06-INV-10** | Leader append-only discipline and follower validated reconciliation | Verified (`TestP06APP04HeartbeatAndShortMatchingBatchPreserveTail`, `TestP06APP05FirstGenuineConflictAndSuffixReplacement`) |
| **P06-INV-11** | Protected committed prefix refusal and global history preservation | Verified (`TestP06APP07ProtectedPrefixOverwriteRefusal`, `TestP06CMT10LeaderCompletenessThroughRepeatedElections`) |
| **P06-INV-12** | AppendEntries confirms only exact durable covered prefix | Verified (`TestP06APP01GenesisAndOrdinaryDurableAppend`, `TestP06CMT06And07MonotoneMatchAndExactValidation`) |
| **P06-INV-13** | Single-generation manifest and atomic hard-state replacement | Verified (`TestP06DUR05HardStateReplacementCrashCuts`, `TestP06DUR08SuffixGenerationReplacement`, `TestP06DUR09GenerationReplacementCrashMatrix`) |
| **P06-INV-14** | Monotone per-peer match and bounded nextIndex search cursor | Verified (`TestP06CMT06And07MonotoneMatchAndExactValidation`, `TestP06CMT08BacktrackingAndAcceleratedHintBounds`) |
| **P06-INV-15** | Current-term majority restriction for direct commit advancement | Verified (`TestP06CMT03ExactQuorumArithmeticAndCurrentTermPredicate`, `TestP06CMT04ReachableOldTermCounterexample`) |
| **P06-INV-16** | Bounded monotonic follower commit within incarnation | Verified (`TestP06APP08BoundedFollowerCommitKnowledge`, `TestP06CMT11And12TranscriptWaitersAndTokens`) |
| **P06-INV-17** | Leader completeness and committed prefix equality across terms | Verified (`TestP06CMT10LeaderCompletenessThroughRepeatedElections`, `TestP06INT04MajorityStoredReplyLostLeaderCrash`) |
| **P06-INV-18** | Contiguous ordered consumer boundary stopping cleanly on error | Verified (`TestP06INT09ConsumerOrderFailuresAndRestartFencing`, `TestNodeSlowAndFailingConsumerIsolation`) |
| **P06-INV-19** | Volatile commit reset to zero on restart before re-acquiring quorum knowledge | Verified (`TestP06INT06RestartAllAndReacquireCommitKnowledge`) |
| **P06-INV-20** | Unique empty internal no-op per leadership promotion | Verified (`TestP06ELC11ExactlyOneLeadershipNoopAndExhaustion`) |
| **P06-INV-21** | Exact proposal identity binding and UNKNOWN_OUTCOME on cancellation or step-down | Verified (`TestP06CMT11And12TranscriptWaitersAndTokens`, `TestNodeCancelProposalWithoutDeletingLog`) |
| **P06-INV-22** | Bounded queues, RPC batches, waiters, and zero slice aliasing | Verified (`TestP06APP10WireBoundsAndMalformedEntryIsolation`, `TestP06CMT09BatchSizingAndCatchUpFairness`) |
| **P06-INV-23** | Isolation of local WAL, test fixtures, and unsupported public write/read routes | Verified (`TestConsensusRuntimeLifecycleRollbackAndTruthfulAPI`, `TestP06INT11BuildGraphIsolationAndRuntimeSecurity`) |
| **P06-INV-24** | Fail-closed ownership, I/O ambiguity handling, and honest acceptance reporting | Verified (`TestP06DUR02ExclusiveDirectoryOwnership`, `TestP06DUR10IOFaultsAndFailClosedState`, `TestP06DUR12CrossFileConsistencyAndLossDetection`) |
| **P06-DUR-01** | Explicit genesis and identity | Verified (`TestP06DUR01ExplicitGenesisAndIdentity`) |
| **P06-DUR-02** | Exclusive directory ownership | Verified (`TestP06DUR02ExclusiveDirectoryOwnership`) |
| **P06-DUR-03** | Binary golden formats and exact bounds | Verified (`TestP06DUR03BinaryGoldenFormatsAndExactBounds`) |
| **P06-DUR-04** | Hard state transitions and illegal vote changes | Verified (`TestP06DUR04HardStateTransitionsAndIllegalVoteChanges`) |
| **P06-DUR-05** | Hard-state replacement crash cuts | Verified (`TestP06DUR05HardStateReplacementCrashCuts`) |
| **P06-DUR-06** | Ordinary append and restart | Verified (`TestP06DUR06OrdinaryAppendAndRestart`) |
| **P06-DUR-07** | Torn append tail versus complete corruption | Verified (`TestP06DUR07TornAppendTailVersusCompleteCorruption`, `FuzzRaftStoreFormats`) |
| **P06-DUR-08** | Suffix generation replacement | Verified (`TestP06DUR08SuffixGenerationReplacement`) |
| **P06-DUR-09** | Generation replacement crash matrix | Verified (`TestP06DUR09GenerationReplacementCrashMatrix`) |
| **P06-DUR-10** | I/O faults and fail-closed state | Verified (`TestP06DUR10IOFaultsAndFailClosedState`) |
| **P06-DUR-11** | Logical index, term and capacity arithmetic | Verified (`TestP06DUR11LogicalIndexTermAndCapacityArithmetic`) |
| **P06-DUR-12** | Cross-file consistency and loss detection | Verified (`TestP06DUR12CrossFileConsistencyAndLossDetection`) |
| **P06-ELC-01** | Genesis election and distinct grants | Verified (`TestP06ELC01GenesisElectionAndDistinctGrants`) |
| **P06-ELC-02** | Vote freshness matrix | Verified (`TestP06ELC02VoteFreshnessMatrix`) |
| **P06-ELC-03** | One vote per term and duplicate grants | Verified (`TestP06ELC03OneVotePerTermAndDuplicateGrants`) |
| **P06-ELC-04** | Persisted vote after process crash | Verified (`TestP06ELC04PersistedVoteAfterProcessCrash`) |
| **P06-ELC-05** | Candidate crash after self-vote | Verified (`TestP06ELC05CandidateCrashAfterSelfVote`) |
| **P06-ELC-06** | Split vote and eventual progress | Verified (`TestP06ELC06SplitVoteAndEventualProgress`) |
| **P06-ELC-07** | Stale timer generation and denied-vote timeout | Verified (`TestP06ELC07StaleTimerGenerationAndDeniedVoteTimeout`) |
| **P06-ELC-08** | Higher term from request with no log match | Verified (`TestP06ELC08HigherTermFromRequestWithNoLogMatch`) |
| **P06-ELC-09** | Higher term from late correlated response | Verified (`TestP06ELC09HigherTermFromLateCorrelatedResponse`) |
| **P06-ELC-10** | Old grants and role transition | Verified (`TestP06ELC10OldGrantsAndRoleTransition`) |
| **P06-ELC-11** | Exactly one leadership no-op and exhaustion | Verified (`TestP06ELC11ExactlyOneLeadershipNoopAndExhaustion`) |
| **P06-ELC-12** | Election safety under generated schedules | Verified (`TestP06ELC12GeneratedElectionSafety`) |
| **P06-APP-01** | Genesis and ordinary durable append | Verified (`TestP06APP01GenesisAndOrdinaryDurableAppend`) |
| **P06-APP-02** | Missing predecessor and conflict hints | Verified (`TestP06APP02MissingPredecessorAndConflictHints`) |
| **P06-APP-03** | Overlapping prefix and append missing suffix | Verified (`TestP06APP03OverlappingPrefixAndAppendMissingSuffix`) |
| **P06-APP-04** | Heartbeat and short matching batch preserve tail | Verified (`TestP06APP04HeartbeatAndShortMatchingBatchPreserveTail`) |
| **P06-APP-05** | First genuine conflict and suffix replacement | Verified (`TestP06APP05FirstGenuineConflictAndSuffixReplacement`) |
| **P06-APP-06** | Same term/index with different bytes | Verified (`TestP06APP06SameTermIndexWithDifferentBytes`) |
| **P06-APP-07** | Protected prefix overwrite refusal | Verified (`TestP06APP07ProtectedPrefixOverwriteRefusal`) |
| **P06-APP-08** | Bounded follower commit knowledge | Verified (`TestP06APP08BoundedFollowerCommitKnowledge`) |
| **P06-APP-09** | Term rejection, cancellation and persistence failure | Verified (`TestP06APP09TermRejectionCancellationAndPersistenceFailure`) |
| **P06-APP-10** | Wire bounds and malformed-entry isolation | Verified (`TestP06APP10WireBoundsAndMalformedEntryIsolation`) |
| **P06-CMT-01** | Self-only durability is not quorum | Verified (`TestP06CMT01SelfOnlyDurabilityIsNotQuorum`) |
| **P06-CMT-02** | Majority of two with one failed follower | Verified (`TestP06CMT02MajorityOfTwoWithOneFailedFollower`) |
| **P06-CMT-03** | Exact quorum arithmetic and current-term predicate | Verified (`TestP06CMT03ExactQuorumArithmeticAndCurrentTermPredicate`) |
| **P06-CMT-04** | Reachable earlier-term majority counterexample | Verified (`TestP06CMT04ReachableOldTermCounterexample`) |
| **P06-CMT-05** | Stale successes after leadership change | Verified (`TestP06CMT05StaleSuccessesAfterLeadershipChange`) |
| **P06-CMT-06** | Duplicates, old failures and monotone match | Verified (`TestP06CMT06And07MonotoneMatchAndExactValidation`) |
| **P06-CMT-07** | Exact match-response validation | Verified (`TestP06CMT06And07MonotoneMatchAndExactValidation`) |
| **P06-CMT-08** | Backtracking and accelerated hint bounds | Verified (`TestP06CMT08BacktrackingAndAcceleratedHintBounds`) |
| **P06-CMT-09** | Batch sizing and catch-up fairness | Verified (`TestP06CMT09BatchSizingAndCatchUpFairness`) |
| **P06-CMT-10** | Leader completeness through repeated elections | Verified (`TestP06CMT10LeaderCompletenessThroughRepeatedElections`) |
| **P06-CMT-11** | Commit hint propagation and transcript convergence | Verified (`TestP06CMT11And12TranscriptWaitersAndTokens`) |
| **P06-CMT-12** | Proposal token, waiters and unknown outcomes | Verified (`TestP06CMT11And12TranscriptWaitersAndTokens`, `TestNodeCancelProposalWithoutDeletingLog`) |
| **P06-INT-01** | Real three-process election and durable progress | Verified (`TestP06INT01RealThreeProcessElectionAndDurableProgress`) |
| **P06-INT-02** | Abrupt follower crash before/after append sync | Verified (`TestP06INT02AbruptFollowerCrashBeforeAndAfterAppendSync`) |
| **P06-INT-03** | Leader failure before durable majority | Verified (`TestP06INT03LeaderFailureBeforeDurableMajority`) |
| **P06-INT-04** | Majority stored, reply lost, leader crash | Verified (`TestP06INT04MajorityStoredReplyLostLeaderCrash`) |
| **P06-INT-05** | Leader killed after diagnostic acknowledgment | Verified (`TestP06INT05LeaderKilledAfterDiagnosticAcknowledgment`) |
| **P06-INT-06** | Restart all and reacquire commit knowledge | Verified (`TestP06INT06RestartAllAndReacquireCommitKnowledge`) |
| **P06-INT-07** | Isolated old leader and asymmetric connectivity | Verified (`TestP06INT07IsolatedOldLeaderAndAsymmetricConnectivity`) |
| **P06-INT-08** | No-majority refusal and later recovery | Verified (`TestP06INT08NoMajorityRefusalAndLaterRecovery`) |
| **P06-INT-09** | Consumer order, failures and restart fencing | Verified (`TestP06INT09ConsumerOrderFailuresAndRestartFencing`, `TestNodeSlowAndFailingConsumerIsolation`) |
| **P06-INT-10** | Generated fault schedules and exact replay | Verified (`TestP06INT10GeneratedFaultSchedulesAndReplay`) |
| **P06-INT-11** | Runtime lifecycle, security and local regressions | Verified (`TestP06INT11BuildGraphIsolationAndRuntimeSecurity`, `TestConsensusRuntimeLifecycleRollbackAndTruthfulAPI`, `TestVeritydConsensusCLIInitVerifyAndRunFailure`, `TestNodeLifecycleElectionProposeAndProbe`) |
| **P06-INT-12** | Final acceptance and reproducible evidence | Verified (`scripts/phase06/main.go`, `TestPhase06VerifyRunnerFailurePropagation`, `TestRequirementsRegistryConsistency`) |

---

## 5. Master System Requirements (Deferred to Phases 07–15)

| Req ID | Guarantee Summary | Master Ref | Owning Phase | Status |
|---|---|---|---|---|
| **NET-01** | Bounded peer/client transport, cluster/member validation, fault simulator | §16 | Phase 05 | VERIFIED NON-RACE (`-race` BLOCKED on Windows) |
| **RAFT-01** | Durable `(CurrentTerm, VotedFor)` persistence before vote/term ack | §11, §25 | Phase 06 | VERIFIED NON-RACE (`-race`/POSIX BLOCKED on Windows) |
| **RAFT-02** | Log matching & safe uncommitted suffix reconciliation | §11, §25 | Phase 06 | VERIFIED NON-RACE (`-race`/POSIX BLOCKED on Windows) |
| **RAFT-03** | Current-term majority commitment restriction & leadership no-op | §11, §25 | Phase 06 | VERIFIED NON-RACE (`-race`/POSIX BLOCKED on Windows) |
| **RSM-01** | Replicated applied-prefix ordering, proposal waiters, post-commit ack | §12, §25 | Phase 07 | VERIFIED `GO` (Linux `ext4`, `-race`, `20261223T141033Z-544`) |
| **SESSION-01** | Replicated session table, original `OutcomeVersion` & result persistence | §8, §25 | Phase 08 | DEFERRED (Phase 08) |
| **READ-01** | Quorum-committed read barrier & linearizable strong reads | §13, §25 | Phase 09 | DEFERRED (Phase 09) |
| **SNAP-01** | Canonical recovery snapshot format & genesis-vs-snapshot replay equivalence | §14, §15, §25 | Phase 10 | DEFERRED (Phase 10) |
| **SNAP-02** | Durable staging, verification, & safe snapshot installation on followers | §14, §25 | Phase 10 | DEFERRED (Phase 10) |
| **COMPACT-01** | Atomic generation manifest & safe prefix compaction | §15, §25 | Phase 11 | DEFERRED (Phase 11) |
| **SDK-01** | Durable client SDK identity-preserving retry, leader discovery, CLI & Docker | §8, §16, §25 | Phase 12 | DEFERRED (Phase 12) |
| **OPS-01** | Distinct cluster directories, locks, telemetry, bounded queues, failpoints | §17, §18, §25 | Phase 12–13 | DEFERRED (Phase 12–13) |
| **TEST-01** | Post-acknowledgment leader kill + retry one-effect transfer acceptance | §21, §25 | Phase 14–15 | DEFERRED (Phase 14–15) |
| **TEST-02** | Independent write-resumption recovery measurement & 20-run campaign | §21, §25 | Phase 14–15 | DEFERRED (Phase 14–15) |

---

## 6. Phase 07 Active Requirements & Verification Catalog (`P07-INV-01`..`26`, `P07-*`)

| Req ID | Statement / Title | Primary Verification |
|---|---|---|
| **P07-INV-01** | Genesis zero root reconstructed strictly from validated Raft log without local WAL | `TestP07INT10BoundaryAndIsolationAudit`, `TestP07INT01RealThreeProcessTransferAndLeaderKill` |
| **P07-INV-02** | Only genuine owner-authorized committed entry reaches production application | `TestP07INT07CheckerNegativeControlsAndPositiveValidTraces`, `TestP07APL01Through07CommitApplyOrderPauseAndStepDown` |
| **P07-INV-03** | Single consecutive committed index per incarnation without gaps or repeated publication | `TestP07APL03060809AtomicPublicationTokensErrorsAndAliasIsolation`, `TestP07ACK020304ReadinessWaiterApplyAndOrder` |
| **P07-INV-04** | Coherent progress invariant `consumed <= published <= commit <= last_log` | `TestP07API01Through08ReplicatedHTTPRoutesReadsStatusAndBudget`, `TestP07APL01Through07CommitApplyOrderPauseAndStepDown` |
| **P07-INV-05** | Published boundary leads owner acknowledgment by at most one entry | `TestP07APL01Through07CommitApplyOrderPauseAndStepDown`, `TestP07INT03AsymmetricLinksAnd06GeneratedRSMSchedules` |
| **P07-INV-06** | Leadership no-op advances boundary without user mutation records or terminal result | `TestP07SEM02Through10PureSemanticsOwnershipAndExtremes`, `TestRefEvaluatorMatchesStateMachineAcrossEdgeCases` |
| **P07-INV-07** | All predicates and mutation computations read strictly one preceding root | `TestP07SEM01PureReuseAndLocalEquivalence`, `TestP07SEM02Through10PureSemanticsOwnershipAndExtremes` |
| **P07-INV-08** | Successful batch mutations share exact entry version and become visible together | `TestP07APL03060809AtomicPublicationTokensErrorsAndAliasIsolation`, `TestP07INT01RealThreeProcessTransferAndLeaderKill` |
| **P07-INV-09** | Deterministic business rejection advances boundary without altering user history | `TestP07SEM02Through10PureSemanticsOwnershipAndExtremes`, `TestRefEvaluatorMatchesStateMachineAcrossEdgeCases` |
| **P07-INV-10** | Historical ReadViews at retained boundaries are immutable and never mix versions | `TestP07APL03060809AtomicPublicationTokensErrorsAndAliasIsolation`, `TestP07API01Through08ReplicatedHTTPRoutesReadsStatusAndBudget` |
| **P07-INV-11** | Identical committed prefix produces equivalent histories & outcomes across replicas/oracle | `TestRefEvaluatorMatchesStateMachineAcrossEdgeCases`, `TestP07INT03AsymmetricLinksAnd06GeneratedRSMSchedules` |
| **P07-INV-12** | No terminal transaction result precedes commitment, root publication, and completion | `TestP07ACK020304ReadinessWaiterApplyAndOrder`, `TestP07INT07CheckerNegativeControlsAndPositiveValidTraces` |
| **P07-INV-13** | Waiter matches exact incarnation, attempt, term, index, and entry SHA-256 | `TestP07ACK05EngineOverwrittenUncommittedProposalResolvesUnknown`, `TestP07INT07CheckerNegativeControlsAndPositiveValidTraces` |
| **P07-INV-14** | Each local attempt selects at most one terminal, rejected, or unknown completion | `TestP07ACK07TerminalSelectedBeforeStepDownStillDelivers`, `TestP07ACK0609CancellationOverloadAndWaiterCleanup` |
| **P07-INV-15** | Losing caller waiter never deletes, cancels, or undoes an admitted Raft entry | `TestP07ACK0609CancellationOverloadAndWaiterCleanup` |
| **P07-INV-16** | Pre-admission negative classification proves command never crossed admission boundary | `TestP07ACK0609CancellationOverloadAndWaiterCleanup`, `TestP07API01Through08ReplicatedHTTPRoutesReadsStatusAndBudget` |
| **P07-INV-17** | Step-down preserves authorized committed application while resolving waiters unknown | `TestP07APL01Through07CommitApplyOrderPauseAndStepDown`, `TestP07ACK07TerminalSelectedBeforeStepDownStillDelivers` |
| **P07-INV-18** | Internal operational/invariant failures fail closed instead of business rejection | `TestP07APL03060809AtomicPublicationTokensErrorsAndAliasIsolation`, `TestP07API10FatalApplicationFaultHaltsServingAndSurvivesQuorum` |
| **P07-INV-19** | Restart does not confuse stored log length with commit before legitimate quorum knowledge | `TestP07REC02_03_08_10EarlierTermRestartAndIncarnationFencing` |
| **P07-INV-20** | Acknowledged committed effects survive leader crashes and lawful quorum recovery | `TestP07INT01RealThreeProcessTransferAndLeaderKill`, `TestP07INT02FailoverRecoveryTrials` |
| **P07-INV-21** | Local/historical read responses state exact snapshot without strong freshness claim | `TestP07API01Through08ReplicatedHTTPRoutesReadsStatusAndBudget`, `TestP07INT03RealProcessPartitionNoQuorumAndMinorityRead` |
| **P07-INV-22** | Bounded ingress bytes, pending waiters, HTTP handlers, and response buffers | `TestP07ACK0609CancellationOverloadAndWaiterCleanup`, `TestP07API03Max256x64KiBReadWithin24MiBAndTightBudgetRefusal`, `TestP07INT08ConcurrencyBoundsAndLeakCheck` |
| **P07-INV-23** | Local WAL durability retained cleanly and isolated from replicated consensus roots | `TestP07REC01Namespaces04FollowerCrash06CommitKill07PublishKill09Corrupt`, `TestP07INT10BoundaryAndIsolationAudit` |
| **P07-INV-24** | Same-identity commands at separate indexes are un-deduplicated; auto-retry stays off | `TestP07INT04CompetingTransfersAnd05DuplicateDemo`, `TestP07API09ACK10OneAttemptClientSecurityAndMalformedResponses` |
| **P07-INV-25** | Exports are diagnostic only; snapshot installation & compaction remain disabled | `TestP07API06Through08PortRollbackShutdownAndFutureSurfaces`, `TestP07INT10BoundaryAndIsolationAudit` |
| **P07-INV-26** | Real process instrumentation separates role, commit, apply, ack, kill, exit, and resumed writes | `TestP07INT01RealThreeProcessTransferAndLeaderKill`, `TestP07INT02FailoverRecoveryTrials` |
| **P07-SEM-01** .. **P07-SEM-10** | Pure shared evaluator, genesis/noop, transfers, structural/business rejection, overflows, deletions (`P07-SEM-01` .. `P07-SEM-10`: P07-SEM-01, P07-SEM-02, P07-SEM-03, P07-SEM-04, P07-SEM-05, P07-SEM-06, P07-SEM-07, P07-SEM-08, P07-SEM-09, P07-SEM-10) | `TestP07SEM01PureReuseAndLocalEquivalence`, `TestP07SEM02Through10PureSemanticsOwnershipAndExtremes`, `TestRefEvaluatorMatchesStateMachineAcrossEdgeCases` |
| **P07-APL-01** .. **P07-APL-10** | Ordered apply feed, lag, private delta, publish-before-ack, tokens, fatal vs rejection, equivalence (`P07-APL-01` .. `P07-APL-10`: P07-APL-01, P07-APL-02, P07-APL-03, P07-APL-04, P07-APL-05, P07-APL-06, P07-APL-07, P07-APL-08, P07-APL-09, P07-APL-10) | `TestP07APL01Through07CommitApplyOrderPauseAndStepDown`, `TestP07APL03060809AtomicPublicationTokensErrorsAndAliasIsolation` |
| **P07-ACK-01** .. **P07-ACK-10** | Leader admission, noop readiness, fast commit, overwritten index, cancel race, step-down, metadata (`P07-ACK-01` .. `P07-ACK-10`: P07-ACK-01, P07-ACK-02, P07-ACK-03, P07-ACK-04, P07-ACK-05, P07-ACK-06, P07-ACK-07, P07-ACK-08, P07-ACK-09, P07-ACK-10) | `TestP07ACK020304ReadinessWaiterApplyAndOrder`, `TestP07ACK05EngineOverwrittenUncommittedProposalResolvesUnknown`, `TestP07ACK0609CancellationOverloadAndWaiterCleanup`, `TestP07ACK07TerminalSelectedBeforeStepDownStillDelivers` |
| **P07-REC-01** .. **P07-REC-10** | Namespace isolation, uncommitted suffix, old-term counterexample, crash cuts, corrupt fail-closed, fencing (`P07-REC-01` .. `P07-REC-10`: P07-REC-01, P07-REC-02, P07-REC-03, P07-REC-04, P07-REC-05, P07-REC-06, P07-REC-07, P07-REC-08, P07-REC-09, P07-REC-10) | `TestP07REC02_03_08_10EarlierTermRestartAndIncarnationFencing`, `TestP07REC01Namespaces04FollowerCrash06CommitKill07PublishKill09Corrupt` |
| **P07-API-01** .. **P07-API-10** | Strict envelope grammar, LOCAL/HISTORICAL reads, budgets, isolated stale local, status, rollback, client (`P07-API-01` .. `P07-API-10`: P07-API-01, P07-API-02, P07-API-03, P07-API-04, P07-API-05, P07-API-06, P07-API-07, P07-API-08, P07-API-09, P07-API-10) | `TestP07API01StrictIngressEnvelopeGrammarAndWorstCaseBound`, `FuzzDecodeClientTxnEnvelope`, `TestP07API01Through08ReplicatedHTTPRoutesReadsStatusAndBudget`, `TestP07API03Max256x64KiBReadWithin24MiBAndTightBudgetRefusal`, `TestP07API09ACK10OneAttemptClientSecurityAndMalformedResponses`, `TestP07API10FatalApplicationFaultHaltsServingAndSurvivesQuorum`, `TestP07API06Through08PortRollbackShutdownAndFutureSurfaces` |
| **P07-INT-01** .. **P07-INT-10** | Real 3-proc transfer+kill, 10 failover trials, partitions, competing txns, duplicate demo, fuzz/sim/negative controls, leaks, benchmarks, manifest (`P07-INT-01` .. `P07-INT-10`: P07-INT-01, P07-INT-02, P07-INT-03, P07-INT-04, P07-INT-05, P07-INT-06, P07-INT-07, P07-INT-08, P07-INT-09, P07-INT-10) | `TestP07INT01RealThreeProcessTransferAndLeaderKill`, `TestP07INT02FailoverRecoveryTrials`, `TestP07INT03RealProcessPartitionNoQuorumAndMinorityRead`, `TestP07INT04CompetingTransfersAnd05DuplicateDemo`, `TestP07INT03AsymmetricLinksAnd06GeneratedRSMSchedules`, `TestP07INT07CheckerNegativeControlsAndPositiveValidTraces`, `TestP07INT08ConcurrencyBoundsAndLeakCheck`, `scripts/phase07/main.go` |

---

## 7. Phase 08 Active Requirements & Invariants (`SESSION-01`, `INV-P08-01`..`30`, `P08-*`)

| Req ID | Statement / Title | Primary Verification |
|---|---|---|
| **SESSION-01** | Original result persistence and retry-safe logical execution | `TestP08INT01AckedTransferKillLeaderRetrySuccessor`, `TestP08INT03And04ResponseLossClientCrashAndRejectedReplay`, `TestP08SEMNormativeSequenceAndEdgeCases`, `TestP08STA02AcceptedResultGoldenBytesAndRejections` |
| **INV-P08-01** | Only structurally valid canonical user commands enter normal admission | `TestP08STA01CanonicalFingerprintAndP08STA06_07_08CombinedExport`, `TestP07API01StrictIngressEnvelopeGrammarAndWorstCaseBound` |
| **INV-P08-02** | Client ID and positive uint64 sequence identify a logical operation | `TestP08SEMNormativeSequenceAndEdgeCases`, `TestP08STA01CanonicalFingerprintAndP08STA06_07_08CombinedExport` |
| **INV-P08-03** | Fingerprint bound to exact canonical payload and logical identity | `TestP08STA01CanonicalFingerprintAndP08STA06_07_08CombinedExport` |
| **INV-P08-04** | Unknown client accepts only seq 1; known accepts checked next sequence | `TestP08SEMNormativeSequenceAndEdgeCases` |
| **INV-P08-05** | Accepted records form a contiguous retained prefix per client | `TestP08SEMNormativeSequenceAndEdgeCases`, `TestP08STA01CanonicalFingerprintAndP08STA06_07_08CombinedExport` |
| **INV-P08-06** | Each accepted sequence has exactly one immutable original result and version | `TestP08STA02AcceptedResultGoldenBytesAndRejections`, `TestP08INT01AckedTransferKillLeaderRetrySuccessor` |
| **INV-P08-07** | Matching replay cannot call evaluator or create key mutations at carrying index | `TestP08STA03_04AtomicCombinedPublicationAndPinnedImmutability`, `TestP08INT01AckedTransferKillLeaderRetrySuccessor` |
| **INV-P08-08** | Conflicting payload cannot expose or replace original record or mutate data | `TestP08SEMNormativeSequenceAndEdgeCases`, `TestP08SIM01And06SessionDedupAcrossPartitionsCrashesAndOldLeader` |
| **INV-P08-09** | Gap cannot create session record, advance last, or mutate data | `TestP08SEMNormativeSequenceAndEdgeCases`, `TestP08SIM01And06SessionDedupAcrossPartitionsCrashesAndOldLeader` |
| **INV-P08-10** | Business rejection is accepted and retained; replay never reevaluates it | `TestP08INT03And04ResponseLossClientCrashAndRejectedReplay`, `TestP08SEMNormativeSequenceAndEdgeCases` |
| **INV-P08-11** | Missing accepted record is fatal, never a new request | `TestP08SEMNormativeSequenceAndEdgeCases`, `TestP08STA03_04AtomicCombinedPublicationAndPinnedImmutability` |
| **INV-P08-12** | Sequence and index arithmetic never wraps; exhausted identity refuses new sequence | `TestP08SEM09CheckedSequenceExhaustion`, `TestP08CLI01_02FileCodecAllStatesAndClusterBinding` |
| **INV-P08-13** | Each authorized nonfatal committed entry advances exactly one applied boundary | `TestP08STA03_04AtomicCombinedPublicationAndPinnedImmutability` |
| **INV-P08-14** | User histories, session state, and boundary publish atomically in one root | `TestP08STA03_04AtomicCombinedPublicationAndPinnedImmutability` |
| **INV-P08-15** | Public buffers and later updates cannot mutate retained bytes or pinned roots | `TestP08STA03_04AtomicCombinedPublicationAndPinnedImmutability` |
| **INV-P08-16** | No uncommitted suffix influences published root or cached results | `TestP08SIM01And06SessionDedupAcrossPartitionsCrashesAndOldLeader` |
| **INV-P08-17** | Every terminal network response requires carrying-entry commit and application | `TestP08INT08OracleAgreementAndAll8NegativeControls`, `TestP08INT01AckedTransferKillLeaderRetrySuccessor` |
| **INV-P08-18** | Original outcome version is distinct from duplicate carrying index | `TestP08INT01AckedTransferKillLeaderRetrySuccessor`, `TestP08SIM01And06SessionDedupAcrossPartitionsCrashesAndOldLeader` |
| **INV-P08-19** | No unfenced local/follower cache hit serves a fresh network retry result | `TestP08SIM01And06SessionDedupAcrossPartitionsCrashesAndOldLeader`, `TestP08INT08OracleAgreementAndAll8NegativeControls` |
| **INV-P08-20** | Raft log is sole distributed recovery authority; client file is not consensus evidence | `TestP08INT01AckedTransferKillLeaderRetrySuccessor`, `TestP08CLI01_02FileCodecAllStatesAndClusterBinding` |
| **INV-P08-21** | Compatible committed-prefix replay reconstructs identical combined state and bytes | `TestP08SIM01And06SessionDedupAcrossPartitionsCrashesAndOldLeader`, `TestP08INT08OracleAgreementAndAll8NegativeControls` |
| **INV-P08-22** | Combined canonical state digest `VDBSTA08` includes retained sessions at cutoff | `TestP08STA01CanonicalFingerprintAndP08STA06_07_08CombinedExport`, `FuzzDecodeCombinedExport` |
| **INV-P08-23** | No hidden TTL, eviction, retirement, prefix deletion, or automatic rotation | `TestP08INT01AckedTransferKillLeaderRetrySuccessor`, `TestP08CLI03_05_08_09LifecycleLockingOrphanAndBusinessRejection` |
| **INV-P08-24** | Incompatible legacy replay semantics and cluster mismatch fail closed before service | `TestP08RTY07LegacyPhase07DirectoryRefused`, `TestP08RTY08ClusterDigestAndAppSemanticsMarker` |
| **INV-P08-25** | Durable pending identity and exact payload precede any client transmission | `TestP08CLI04_06_10AtomicFailureMatrix`, `TestP08INT08OracleAgreementAndAll8NegativeControls` |
| **INV-P08-26** | Unknown, refusal, and not-admitted attempts never advance durable client sequence | `TestP08RTY01_02_03_04RetryControllerSemantics` |
| **INV-P08-27** | Accepted result durably saved before next sequence; restart recovers unconsumed result | `TestP08CLI03_05_08_09LifecycleLockingOrphanAndBusinessRejection`, `TestP08INT03And04ResponseLossClientCrashAndRejectedReplay` |
| **INV-P08-28** | Stable exclusive client-file ownership and atomic replacement prevent torn progression | `TestP08CLI03_05_08_09LifecycleLockingOrphanAndBusinessRejection`, `TestP08CLI04_06_10AtomicFailureMatrix`, `FuzzDecodeClientSessionFile` |
| **INV-P08-29** | Cancellation stops new attempts but cannot undo admitted server commands | `TestP08RTY01_02_03_04RetryControllerSemantics`, `TestP07ACK0609CancellationOverloadAndWaiterCleanup` |
| **INV-P08-30** | Response validation and retry budget never turn uncertain evidence into progression | `TestP08RTY01_02_03_04RetryControllerSemantics`, `TestP08INT03And04ResponseLossClientCrashAndRejectedReplay` |
| **P08-INT-01** | Real 3-process transfer, kill leader, retry successor | `TestP08INT01AckedTransferKillLeaderRetrySuccessor` |
| **P08-INT-02** | Measure actual recovery availability (10 real trials) | `TestP08INT02RecoveryAvailabilityTrials` |
| **P08-INT-03** | Response discarded and client restarted | `TestP08INT03And04ResponseLossClientCrashAndRejectedReplay` |
| **P08-INT-04** | Rejected operation response lost, state later changes | `TestP08INT03And04ResponseLossClientCrashAndRejectedReplay` |
| **P08-INT-08** | Independent oracle and 8 negative controls | `TestP08INT08OracleAgreementAndAll8NegativeControls` |
| **P08-RTY-07** | Application epoch legacy refusal | `TestP08RTY07LegacyPhase07DirectoryRefused` |
| **P08-RTY-08** | Marker and identity validation | `TestP08RTY08ClusterDigestAndAppSemanticsMarker` |
| **P08-RTY-09** | Positive replay deduplication replacing Phase 07 limitation test | `TestP07INT04CompetingTransfersAnd05DuplicateDemo` |
| **P08-INT-10** | Final Phase 08 release-gate audit | `scripts/phase08/main.go`, `TestRequirementsRegistryConsistency` |
| **READ-01** | Strong linearizable read fence (`POST /v2/read`) | `TestP09INT01And02_IsolatedStaleLeaderVsSuccessorWrite`, `TestP09BAR01_03_06_FreshBarriersCorrelationAndCommitVsApply`, `TestP09INT04_ApplicationLagAndExactCutRace` |
| **P09-INV-01** | Committed-only visibility | `TestP09BAR01_03_06_FreshBarriersCorrelationAndCommitVsApply`, `TestP09INT01And02_IsolatedStaleLeaderVsSuccessorWrite` |
| **P09-INV-02** | Explicit consistency (`LINEARIZABLE` default, no downgrade) | `TestP09API01_02_03_04_StrictReadV2ParsingAndLimits`, `TestP09API05_06_07_09_ExactMetadataPositionalAndMemoryReservation` |
| **P09-INV-03** | Fresh barrier per strong read attempt | `TestP09BAR01_03_06_FreshBarriersCorrelationAndCommitVsApply` |
| **P09-INV-04** | Legal barrier admission on ready leader only | `TestP09BAR01_03_06_FreshBarriersCorrelationAndCommitVsApply`, `TestP09API01_02_03_04_StrictReadV2ParsingAndLimits` |
| **P09-INV-05** | Ordinary durable append and current-term majority commit | `TestP09BAR01_03_06_FreshBarriersCorrelationAndCommitVsApply`, `TestP09BAR07_09_10_StepDownBeforeAuthConservativeAndStorageFailure` |
| **P09-INV-06** | Exact term/index/kind/incarnation authorization | `TestP09BAR01_03_06_FreshBarriersCorrelationAndCommitVsApply` |
| **P09-INV-07** | Exact cutoff `B` even on advanced root | `TestP09VIEW03_LaterRootEarlierExactCut`, `TestP09INT04_ApplicationLagAndExactCutRace` |
| **P09-INV-08** | Single atomic snapshot per multi-key batch | `TestP09API05_06_07_09_ExactMetadataPositionalAndMemoryReservation`, `TestP09REC06_07_LinearizabilityCheckerControlsAndInconclusive` |
| **P09-INV-09** | Correct presence, empty value, tombstone, and mutation metadata | `TestP09API05_06_07_09_ExactMetadataPositionalAndMemoryReservation`, `TestP09REC05_IndependentPrefixOraclePositiveAndNegative` |
| **P09-INV-10** | Real-time nonoverlap precedence | `TestP09REC06_07_LinearizabilityCheckerControlsAndInconclusive`, `TestP09INT01And02_IsolatedStaleLeaderVsSuccessorWrite` |
| **P09-INV-11** | Minority safety (isolated old leader rejects strong read) | `TestP09INT01And02_IsolatedStaleLeaderVsSuccessorWrite`, `TestP09INT03_MajorityAndNoQuorum` |
| **P09-INV-12** | Role fencing (cancel before auth; immutable after auth) | `TestP09BAR07_09_10_StepDownBeforeAuthConservativeAndStorageFailure`, `TestP09REC08And09_DeterministicBarrierReplacementAndReplay` |
| **P09-INV-13** | Application lag blocks authorization | `TestP09INT04_ApplicationLagAndExactCutRace`, `TestP09BAR01_03_06_FreshBarriersCorrelationAndCommitVsApply` |
| **P09-INV-14** | Minimum bound enforcement and exact `AT_VERSION` | `TestP09INT01And02_IsolatedStaleLeaderVsSuccessorWrite`, `TestP09INT06And07_KillLeaderRetryFullRestartAndBarrierReplay` |
| **P09-INV-15** | Version zero is empty genesis under readiness gate | `TestP09API05_06_07_09_ExactMetadataPositionalAndMemoryReservation` |
| **P09-INV-16** | Read barrier has no user/session side effect | `TestP09BAR01_03_06_FreshBarriersCorrelationAndCommitVsApply`, `TestP09INT06And07_KillLeaderRetryFullRestartAndBarrierReplay` |
| **P09-INV-17** | Reads preserve accepted session records and client files | `TestP09INT06And07_KillLeaderRetryFullRestartAndBarrierReplay` |
| **P09-INV-18** | Cancellation releases local waiters without deleting log entries | `TestP09BAR07_09_10_StepDownBeforeAuthConservativeAndStorageFailure` |
| **P09-INV-19** | Incarnation separation across restarts | `TestP09VIEW09_VersionNotifierNoLostWakeupsAndBounds`, `TestP09INT06And07_KillLeaderRetryFullRestartAndBarrierReplay` |
| **P09-INV-20** | Recovery readiness gating | `TestP09INT06And07_KillLeaderRetryFullRestartAndBarrierReplay` |
| **P09-INV-21** | Failure honesty (no partial or downgraded success) | `TestP09API01_02_03_04_StrictReadV2ParsingAndLimits`, `TestP09INT01And02_IsolatedStaleLeaderVsSuccessorWrite` |
| **P09-INV-22** | Bounded resource use and cleanup | `TestP09API05_06_07_09_ExactMetadataPositionalAndMemoryReservation`, `TestP09VIEW09_VersionNotifierNoLostWakeupsAndBounds` |
| **P09-INV-23** | Lost-wakeup-free `VersionNotifier` | `TestP09VIEW09_VersionNotifierNoLostWakeupsAndBounds` |
| **P09-INV-24** | Format compatibility (`VDBAPP01` epoch 8 preserved) | `TestP09INT06And07_KillLeaderRetryFullRestartAndBarrierReplay` |
| **P09-INV-25** | Cross-replica exact-cut historical equivalence | `TestP09INT01And02_IsolatedStaleLeaderVsSuccessorWrite` |
| **P09-INV-26** | No read lease, `ReadIndex`, compaction, or pruning | `TestP09BAR01_03_06_FreshBarriersCorrelationAndCommitVsApply` |
| **P09-INV-27** | Trace authenticity and real subprocess evidence | `TestP09INT01And02_IsolatedStaleLeaderVsSuccessorWrite`, `TestP09INT09_ReadAndWriteRecoveryTrials` |
| **P09-INV-28** | Regression preservation and fuzz validation | `FuzzDecodeReadV2Request`, `FuzzDecodeReadV2Response`, `TestP09INT06And07_KillLeaderRetryFullRestartAndBarrierReplay` |
| **P09-INT-01** | Isolated former leader rejects fresh strong read | `TestP09INT01And02_IsolatedStaleLeaderVsSuccessorWrite` |
| **P09-INT-02** | Successor strong read sees complete transfer | `TestP09INT01And02_IsolatedStaleLeaderVsSuccessorWrite` |
| **P09-INT-03** | Strong reads with one member down and no quorum | `TestP09INT03_MajorityAndNoQuorum` |
| **P09-INT-04** | Application lag and exact snapshot race | `TestP09INT04_ApplicationLagAndExactCutRace` |
| **P09-INT-06** | Acknowledged leader kill, retry, and strong visibility | `TestP09INT06And07_KillLeaderRetryFullRestartAndBarrierReplay` |
| **P09-INT-07** | Complete cluster restart and reestablished strong reads | `TestP09INT06And07_KillLeaderRetryFullRestartAndBarrierReplay` |
| **P09-INT-09** | Read and write recovery measurements (10 trials) | `TestP09INT09_ReadAndWriteRecoveryTrials` |
| **P09-INT-10** | Final Phase 09 release-gate audit | `scripts/phase09/main.go`, `TestRequirementsRegistryConsistency` |
| **SNAP-01** | Snapshot replay equivalence (`VDBSNP01` / `VDBSTA08`) | `TestP10RPL01_02_03_04_05_ThreePathReplayEquivalence`, `TestP10IMG02_03_04_05_ExactCutoffRoundTripAndCrossSection`, `TestP10INT01_MultiChunkSnapshotInstallAndNoCompaction` |
| **SNAP-02** | Safe snapshot installation (`VDBRMF02` / `InstallSnapshot`) | `TestP10DUR_InstallSnapshotPairSuffixAndRetainedFiles`, `TestP10INS_BaseAwareEngineVoteAppendAndConflict`, `TestP10INT03_KillBeforePublishAndPostInstallRestart` |
| **P10-INV-01** | Canonical `VDBSNP01` format and exact genesis size | `TestP10IMG01_GenesisExactOffsetsAndRoundTrip`, `FuzzDecodeSnapshot` |
| **P10-INV-02** | Exact-cutoff `VDBSTA08` round-trip and cross-section consistency | `TestP10IMG02_03_04_05_ExactCutoffRoundTripAndCrossSection` |
| **P10-INV-03** | Three-path replay equivalence across snapshot and suffix | `TestP10RPL01_02_03_04_05_ThreePathReplayEquivalence` |
| **P10-INV-04** | Atomic `VDBRMF02` dual selection and `VDBRMF01` compatibility | `TestP10DUR_ManifestV2ExactFormatAndValidation`, `TestP10DUR_LocalCheckpointPreservesLogAndUpgradesManifest` |
| **P10-INV-05** | Local checkpoint preserves `BaseIndex=0` and full log | `TestP10DUR_LocalCheckpointPreservesLogAndUpgradesManifest`, `TestP10DUR_CaptureLocalCheckpointRoundTrip` |
| **P10-INV-06** | `InstallSnapshotPair` preserves suffix, hard state, and old files | `TestP10DUR_InstallSnapshotPairSuffixAndRetainedFiles` |
| **P10-INV-07** | Bounded contiguous staging with exact duplicate verification | `TestP10XFR_StagingContiguousDuplicatesAndRejection` |
| **P10-INV-08** | Base-aware Raft voting, append, and compacted conflict hints | `TestP10INS_BaseAwareEngineVoteAppendAndConflict` |
| **P10-INV-09** | `ReceiptStaged` never advances `matchIndex` and `applyGen` fences stale acks | `TestP10XFR_ReceiptStagedNeverAdvancesMatchAndApplyGenFence` |
| **P10-INT-01** | Multi-chunk transfer, idempotent re-send, and no compaction | `TestP10INT01_MultiChunkSnapshotInstallAndNoCompaction` |
| **P10-INT-03** | Kill after `VDBRMF02` rename before root publication and restart | `TestP10INT03_KillBeforePublishAndPostInstallRestart` |
| **P10-INT-06** | Mixed checkpoints full cluster restart convergence | `TestP10INT06_MixedCheckpointsFullRestart` |
| **P10-INT-09** | Ten recovery trials from checkpointed cluster | `TestP10INT09_TenRecoveryTrials` |
| **P10-INT-10** | Final Phase 10 release-gate audit | `scripts/phase10/main.go`, `TestRequirementsRegistryConsistency` |
| **COMPACT-01** | Atomic generation manifest compaction (`VDBRMF02` / `VDBRLG01`) | `TestP11LOG01_BaseAwareLookupRangeAndErrors`, `TestP11DUR05_06_07_08_PinProtectionReclamationOrphansAndCorruptFailClosed`, `TestP11INT01_AutoOfflineFollowerCompactionAndCatchUp` |
| **P11-INV-01** | Compaction target strictly equals selected committed/applied `S` | `TestP11LOG01_BaseAwareLookupRangeAndErrors`, `TestP11LOG04_05_ExactSuffixHeaderOnlyAndSubsequentAppend` |
| **P11-INV-02** | Exact uncommitted suffix preservation and header-only base | `TestP11LOG04_05_ExactSuffixHeaderOnlyAndSubsequentAppend` |
| **P11-INV-03** | Optimistic `mutationRev` revalidation rejects concurrent append/conflict/supersession | `TestP11LOG06_07_08_ConcurrentAppendConflictAndSupersession` |
| **P11-INV-04** | Reference-counted pin protection and restricted orphan reclamation | `TestP11DUR05_06_07_08_PinProtectionReclamationOrphansAndCorruptFailClosed` |
| **P11-INV-05** | Corrupt or missing selected snapshot/log fails closed without fallback | `TestP11DUR05_06_07_08_PinProtectionReclamationOrphansAndCorruptFailClosed` |
| **P11-INV-06** | Automatic snapshot fallback when `prevIndex < BaseIndex` without match fabrication | `TestP11RFT04_06_07_AutoSnapshotBranchAndCompactionNoMatchFabrication`, `TestP11INT01_AutoOfflineFollowerCompactionAndCatchUp` |
| **P11-INV-07** | Conservative policy thresholds, cadence, backoff, and disabled safety | `TestP11POL01_02_03_04_ThresholdsClockBackoffAndDisabled` |
| **P11-INT-01** | Automatic offline-follower compaction, reclamation, catch-up, and successor replay | `TestP11INT01_AutoOfflineFollowerCompactionAndCatchUp` |
| **P11-INT-02** | Compacted node restart with only authoritative files and historical reads `< B` | `TestP11INT02_CompactedRestartOnlyAuthoritativeFiles` |
| **P11-INT-04** | Kill after compaction manifest sync before publish recovers new base | `TestP11INT04_KillAfterCompactionManifestSyncBeforePublish` |
| **P11-INT-09** | Ten leader-kill recovery trials on compacted cluster | `TestP11INT09_TenCompactedRecoveryTrials` |
| **P11-INT-10** | Final Phase 11 release-gate audit | `scripts/phase11/main.go`, `TestRequirementsRegistryConsistency` |
| **SDK-01** | Identity-preserving retry SDK, CLI, and native launcher | `TestP12SDK02_03_05_GoldenOwnershipAndTransfer`, `TestP12SDK04_08_09_ValidationRedirectAndEndpointSafety`, `TestP12SES07_08_MalformedThenReplayAndStickyUnknown`, `TestP12SES05_ResultPersistFailedSeparatesRemoteAcceptance`, `TestP12SDK10_CloseBorrowedTransportAndSessionIsolation`, `TestP12NAT01_PlanValidationAndPortBounds`, `TestP12NAT02_ExplicitInitAndInterruptedResume`, `TestP12INT01_And_CLI_NativeCleanQuickstart`, `TestP12INT02_AcknowledgedLeaderKillAndExactReplay`, `TestP12INT03_TenNativeFreshWriteRecoveryTrials`, `TestP12NAT05_OccupiedPortPreservesSentinelAndData` |
| **P12-I01** | CLI and SDK execute user requests through public database API | `TestP12INT01_And_CLI_NativeCleanQuickstart` |
| **P12-I02** | Durable logical client retains cluster-bound identity and canonical bytes | `TestP12SES07_08_MalformedThenReplayAndStickyUnknown`, `TestP12INT02_AcknowledgedLeaderKillAndExactReplay` |
| **P12-I03** | No transmission precedes confirmed local PENDING persistence | `TestP12SES05_ResultPersistFailedSeparatesRemoteAcceptance` |
| **P12-I04** | Accepted success and business rejection preserve canonical bytes and original version | `TestP12INT01_And_CLI_NativeCleanQuickstart`, `TestP12INT02_AcknowledgedLeaderKillAndExactReplay` |
| **P12-I05** | Gap and conflict decisions do not consume pending sequence | `TestP12INT02_AcknowledgedLeaderKillAndExactReplay` |
| **P12-I06** | Later nonadmission cannot erase uncertainty of earlier ambiguous attempt | `TestP12SES07_08_MalformedThenReplayAndStickyUnknown` |
| **P12-I07** | Local result persistence failure never implies rollback or advances sequence | `TestP12SES05_ResultPersistFailedSeparatesRemoteAcceptance` |
| **P12-I08** | Receipt acknowledgment is explicit and never implicit on close | `TestP12INT01_And_CLI_NativeCleanQuickstart`, `TestP12SDK10_CloseBorrowedTransportAndSessionIsolation` |
| **P12-I09** | Exclusive durable session ownership enforced before network submission | `TestP12SDK10_CloseBorrowedTransportAndSessionIsolation` |
| **P12-I11** | Terminal response verification binds cluster, member, attempt, and identity | `TestP12SDK04_08_09_ValidationRedirectAndEndpointSafety` |
| **P12-I12** | Endpoint allowlist cannot expand via redirects or leader hints | `TestP12SDK04_08_09_ValidationRedirectAndEndpointSafety`, `TestP12SES07_08_MalformedThenReplayAndStickyUnknown` |
| **P12-I14** | Strong reads never silently downgrade; AT_VERSION 0 distinct from omitted | `TestP12SDK04_08_09_ValidationRedirectAndEndpointSafety`, `TestP12INT01_And_CLI_NativeCleanQuickstart` |
| **P12-I15** | Multi-key reads preserve order and single snapshot with empty binary values | `TestP12INT01_And_CLI_NativeCleanQuickstart` |
| **P12-I16** | CLI JSON stdout and exit codes distinguish accepted, refused, unknown, and I/O errors | `TestP12INT01_And_CLI_NativeCleanQuickstart`, `TestP12INT02_AcknowledgedLeaderKillAndExactReplay` |
| **P12-I17** | Explicit init creates one cluster UUID and three distinct members with resume | `TestP12NAT01_PlanValidationAndPortBounds`, `TestP12NAT02_ExplicitInitAndInterruptedResume` |
| **P12-I21** | Child signaling uses verified live OS handles only | `TestP12INT02_AcknowledgedLeaderKillAndExactReplay`, `TestP12NAT05_OccupiedPortPreservesSentinelAndData` |
| **P12-I22** | Graceful down and restart preserve all durable state | `TestP12INT01_And_CLI_NativeCleanQuickstart` |
| **P12-I23** | Passive health checks do not append logged read barriers | `TestP12INT01_And_CLI_NativeCleanQuickstart` |
| **P12-I29** | Post-ack leader kill and exact successor replay preserve one effect and version T | `TestP12INT02_AcknowledgedLeaderKillAndExactReplay` |
| **P12-INT-03** | Ten real native leader-kill to fresh-write recovery trials | `TestP12INT03_TenNativeFreshWriteRecoveryTrials` |
| **P12-INT-10** | Final Phase 12 verification runner and registry consistency | `scripts/phase12/main.go`, `TestRequirementsRegistryConsistency` |
| **OPS-01** | Distinct cluster directories, bounded observability, and fault isolation | `TestP13LOG01_04_TypedGrammarAndSanitization`, `TestP13LOG05_QueueSaturationAndWriterError`, `TestP13LOG06_07_08_SamplingRotationAndClockSafety`, `TestP13MET01_02_03_04_ExpositionCardinalityAndBuckets`, `TestP13FLT01_ReleaseBinaryHasNoFaultSurface`, `TestP13FLT02_03_07_LifecycleAndIncarnationFencing`, `TestP13LOG09_EVD03_04_05_AnalyzerAndNegativeControls`, `TestP13MET01_06_09_LiveOpsMetricsPassiveHealthAndRedaction`, `TestP13OPS01_02_EVD01_02_FiveReplayAndFiveFreshWriteTrials`, `TestP13OPS03_And_EVD06_MinorityStaleLeaderAndTelemetryModes` |
| **P13-INV-01** | No observer authority over consensus or recovery | `TestP13LOG05_QueueSaturationAndWriterError`, `TestP13MET01_06_09_LiveOpsMetricsPassiveHealthAndRedaction` |
| **P13-INV-06** | Passive health checks never append barriers or mutate state | `TestP13MET01_06_09_LiveOpsMetricsPassiveHealthAndRedaction` |
| **P13-INV-09** | Bounded telemetry queue, record, scrape, and log retention | `TestP13LOG05_QueueSaturationAndWriterError`, `TestP13LOG06_07_08_SamplingRotationAndClockSafety` |
| **P13-INV-10** | Redacted default telemetry without secret or value leaks | `TestP13LOG01_04_TypedGrammarAndSanitization`, `TestP13MET01_06_09_LiveOpsMetricsPassiveHealthAndRedaction` |
| **P13-INV-11** | Finite enumerated metric dimensions under 2048 series cap | `TestP13MET01_02_03_04_ExpositionCardinalityAndBuckets` |
| **P13-INV-18** | Release binaries expose no fault-control routes or flags | `TestP13FLT01_ReleaseBinaryHasNoFaultSurface` |
| **P13-INV-21** | Incarnation fencing cancels stale fixture actions on restart | `TestP13FLT02_03_07_LifecycleAndIncarnationFencing` |
| **P13-INV-25** | Minority isolated stale leader refuses strong reads | `TestP13OPS03_And_EVD06_MinorityStaleLeaderAndTelemetryModes` |
| **P13-INV-28** | Evidence analyzer rejects missing, duplicate, stale, or tampered artifacts | `TestP13LOG09_EVD03_04_05_AnalyzerAndNegativeControls` |
| **P13-EVD-01** | Five real fresh-write recovery trials after leader exit | `TestP13OPS01_02_EVD01_02_FiveReplayAndFiveFreshWriteTrials` |
| **P13-EVD-02** | Five acknowledged-transfer kill and exact successor replay trials | `TestP13OPS01_02_EVD01_02_FiveReplayAndFiveFreshWriteTrials` |
| **P13-EVD-10** | Final Phase 13 verification runner and registry consistency | `scripts/phase13/main.go`, `TestRequirementsRegistryConsistency` |
| **TEST-01** | Post-ack leader kill and retry (named + 20 valid target trials) | `TestPostAckLeaderFailureRetryExactlyOnce`, `TestP14ACC02_TwentyValidTargetTrials` |
| **TEST-02** | Separate 20-trial exit-gated fresh-write recovery cohort | `TestP14ACC04_TwentyExitGatedFreshWriteTrials` |
| **P14-INV-01** | Durable vote uniqueness across restarts | `TestP14RFT09_ThreeHundredSeedScheduleCampaign`, `TestP06ELC04PersistedVoteAfterProcessCrash` |
| **P14-INV-02** | Election safety (at most one leader per term) | `TestP14RFT09_ThreeHundredSeedScheduleCampaign`, `TestP06ELC12GeneratedElectionSafety` |
| **P14-INV-03** | Prefix identity and same-term conflict refusal | `TestP14RFT09_ThreeHundredSeedScheduleCampaign`, `TestP06APP06SameTermIndexWithDifferentBytes` |
| **P14-INV-04** | Committed-prefix preservation across elections | `TestP14RFT09_ThreeHundredSeedScheduleCampaign`, `TestP06CMT10LeaderCompletenessThroughRepeatedElections` |
| **P14-INV-05** | Current-term majority commitment restriction | `TestP06CMT04ReachableOldTermCounterexample`, `TestP14RFT09_ThreeHundredSeedScheduleCampaign` |
| **P14-INV-06** | Consecutive applied prefix with no skips | `TestP14MDL04_SequentialModelCampaign`, `TestP14RFT10_TransitionOrderRacesAndCleanup` |
| **P14-INV-07** | Atomic multi-key batch visibility | `TestP14MDL05_06_NegativeControls`, `TestPostAckLeaderFailureRetryExactlyOnce` |
| **P14-INV-08** | Deterministic business failure reproduction | `TestP14MDL01_02_03_IndependenceAndSequentialOracle`, `TestP14MDL04_SequentialModelCampaign` |
| **P14-INV-09** | Acknowledgment safety bound to commit and apply | `TestP14MDL05_06_NegativeControls`, `TestP14RFT10_TransitionOrderRacesAndCleanup` |
| **P14-INV-10** | Identity effect uniqueness (at-most-once execution) | `TestPostAckLeaderFailureRetryExactlyOnce`, `TestP14ACC02_TwentyValidTargetTrials`, `TestP14BEN04_MixedHighContentionStress` |
| **P14-INV-11** | Immutable outcome retention across replays | `TestP14MDL01_02_03_IndependenceAndSequentialOracle`, `TestPostAckLeaderFailureRetryExactlyOnce` |
| **P14-INV-12** | Refusal semantics for gaps and conflicts | `TestP14MDL01_02_03_IndependenceAndSequentialOracle`, `TestPostAckLeaderFailureRetryExactlyOnce` |
| **P14-INV-13** | Durable client progression (`PENDING` -> `RESULT_READY`) | `TestP12SES07_08_MalformedThenReplayAndStickyUnknown`, `TestP08INT03And04ResponseLossClientCrashAndRejectedReplay` |
| **P14-INV-14** | Strong read fresh barrier authorization | `TestP14MDL05_06_NegativeControls`, `TestP09INT01And02_IsolatedStaleLeaderVsSuccessorWrite` |
| **P14-INV-15** | Real-time serializability and ambiguity handling | `TestP14MDL07_08_09_OverlapAmbiguityBruteForceAndBudget`, `TestP14MDL10_TwoHundredMixedHistoriesCampaign` |
| **P14-INV-16** | Exact cut matching for strong, historical, and local reads | `TestP14MDL05_06_NegativeControls`, `TestPostAckLeaderFailureRetryExactlyOnce` |
| **P14-INV-17** | Version bounds and ternary metadata distinction | `TestP14MDL01_02_03_IndependenceAndSequentialOracle`, `TestPostAckLeaderFailureRetryExactlyOnce` |
| **P14-INV-18** | No-quorum safety refuses fresh strong successes | `TestPostAckLeaderFailureRetryExactlyOnce`, `TestP09INT03_MajorityAndNoQuorum` |
| **P14-INV-19** | Snapshot completeness and replay equivalence | `TestP10RPL01_02_03_04_05_ThreePathReplayEquivalence`, `TestP14BEN06_SnapshotCompactionRestartMetrics` |
| **P14-INV-20** | Selected generation manifest integrity | `TestP10INT03_KillBeforePublishAndPostInstallRestart`, `TestP11INT04_KillAfterCompactionManifestSyncBeforePublish` |
| **P14-INV-21** | Safe prefix reclamation with pin protection | `TestP11DUR05_06_07_08_PinProtectionReclamationOrphansAndCorruptFailClosed`, `TestP11INT01_AutoOfflineFollowerCompactionAndCatchUp` |
| **P14-INV-22** | Verified snapshot catch-up without staged match | `TestP10XFR_ReceiptStagedNeverAdvancesMatchAndApplyGenFence`, `TestP11INT01_AutoOfflineFollowerCompactionAndCatchUp` |
| **P14-INV-23** | Restart authorization and common-cut convergence | `TestPostAckLeaderFailureRetryExactlyOnce`, `TestP06INT06RestartAllAndReacquireCommitKnowledge` |
| **P14-INV-24** | Fault control isolation from release binaries | `TestP13FLT01_ReleaseBinaryHasNoFaultSurface`, `TestCLISubprocessUnsupported` |
| **P14-INV-25** | Bounded resource usage and cleanup | `TestP13LOG05_QueueSaturationAndWriterError`, `TestP13MET01_02_03_04_ExpositionCardinalityAndBuckets` |
| **P14-INV-26** | Oracle independence and negative controls | `TestP14MDL01_02_03_IndependenceAndSequentialOracle`, `TestP14MDL05_06_NegativeControls`, `TestP14MDL07_08_09_OverlapAmbiguityBruteForceAndBudget` |
| **P14-INV-27** | Manifest SHA-256 and evidence integrity | `TestP14BEN09_And_ACC08_10_StatsAuditAndManifestControls`, `scripts/phase14/main.go` |
| **P14-INV-28** | Complete trial accounting and invalid-cut separation | `TestP14BEN09_And_ACC08_10_StatsAuditAndManifestControls`, `TestP14ACC02_TwentyValidTargetTrials` |
| **P14-INV-29** | Honest integer-nanosecond recovery and benchmark statistics | `TestP14BEN09_And_ACC08_10_StatsAuditAndManifestControls`, `TestP14ACC04_TwentyExitGatedFreshWriteTrials`, `TestP14BEN01_LocalDurableBaseline`, `TestP14BEN02_03_DistributedBenchMatrix` |
| **P14-INV-30** | Nonregression and deterministic reducer verification | `TestP14RFT09_DeterministicScheduleReducer`, `TestRequirementsRegistryConsistency` |
| **P15-INV-01** | Candidate identity and frozen provenance | `scripts/phase15/main.go`, `TestRequirementsRegistryConsistency` |
| **P15-INV-02** | Evidence authenticity of observed results | `TestP14BEN09_And_ACC08_10_StatsAuditAndManifestControls`, `scripts/phase15/main.go` |
| **P15-INV-03** | Durable local acknowledgment and WAL recovery | `TestLocalCrashKillAfterExternalAck`, `TestTxnCrashPostSyncAndRejectedMatrix` |
| **P15-INV-04** | Consensus authority for replicated state | `TestP07INT10BoundaryAndIsolationAudit`, `TestP06INT11BuildGraphIsolationAndRuntimeSecurity` |
| **P15-INV-05** | Stable elections and durable votes | `TestP06ELC04PersistedVoteAfterProcessCrash`, `TestP14RFT09_ThreeHundredSeedScheduleCampaign` |
| **P15-INV-06** | Current-term quorum commitment | `TestP06CMT04ReachableOldTermCounterexample`, `TestP14RFT09_ThreeHundredSeedScheduleCampaign` |
| **P15-INV-07** | Exact response correlation and stale fencing | `TestP05LIF02FullResponseCorrelationMatrix`, `TestP06CMT05StaleSuccessesAfterLeadershipChange` |
| **P15-INV-08** | Committed-only prefix application | `TestP06INT06RestartAllAndReacquireCommitKnowledge`, `TestP14RFT10_TransitionOrderRacesAndCleanup` |
| **P15-INV-09** | Atomic logical publication of batches | `TestP14MDL05_06_NegativeControls`, `TestPostAckLeaderFailureRetryExactlyOnce` |
| **P15-INV-10** | Deterministic decisions and failure taxonomy | `TestP14MDL04_SequentialModelCampaign`, `TestP14BEN04_MixedHighContentionStress` |
| **P15-INV-11** | Terminal acknowledgment follows commit and apply | `TestP07APL01Through07CommitApplyOrderPauseAndStepDown`, `TestP14RFT10_TransitionOrderRacesAndCleanup` |
| **P15-INV-12** | Logical identity preservation across retries | `TestPostAckLeaderFailureRetryExactlyOnce`, `TestP14ACC02_TwentyValidTargetTrials` |
| **P15-INV-13** | Immutable original results and refusal semantics | `TestP14MDL01_02_03_IndependenceAndSequentialOracle`, `TestPostAckLeaderFailureRetryExactlyOnce` |
| **P15-INV-14** | Client crash safety across `PENDING` and `RESULT_READY` | `TestP08INT03And04ResponseLossClientCrashAndRejectedReplay`, `TestP12SES05_ResultPersistFailedSeparatesRemoteAcceptance` |
| **P15-INV-15** | Fresh strong read barrier and stale leader refusal | `TestP09INT01And02_IsolatedStaleLeaderVsSuccessorWrite`, `TestP13OPS03_And_EVD06_MinorityStaleLeaderAndTelemetryModes` |
| **P15-INV-16** | Explicit `LOCAL` and `AT_VERSION` read semantics | `TestP12INT01_And_CLI_NativeCleanQuickstart`, `TestPostAckLeaderFailureRetryExactlyOnce` |
| **P15-INV-17** | Canonical snapshot completeness and equivalence | `TestP10RPL01_02_03_04_05_ThreePathReplayEquivalence`, `TestP14BEN06_SnapshotCompactionRestartMetrics` |
| **P15-INV-18** | Safe durable manifest selection | `TestP10INT03_KillBeforePublishAndPostInstallRestart`, `TestP11INT04_KillAfterCompactionManifestSyncBeforePublish` |
| **P15-INV-19** | Physical log reclamation preserves history and suffix | `TestP11DUR05_06_07_08_PinProtectionReclamationOrphansAndCorruptFailClosed`, `TestP11INT01_AutoOfflineFollowerCompactionAndCatchUp` |
| **P15-INV-20** | Verified lagging follower snapshot catch-up | `TestP10XFR_ReceiptStagedNeverAdvancesMatchAndApplyGenFence`, `TestP11INT01_AutoOfflineFollowerCompactionAndCatchUp` |
| **P15-INV-21** | Non-destructive deployment and ownership locks | `TestP12INT01_And_CLI_NativeCleanQuickstart`, `TestP12NAT05_OccupiedPortPreservesSentinelAndData` |
| **P15-INV-22** | Bounded queues, retries, staging, and telemetry | `TestP13LOG05_QueueSaturationAndWriterError`, `TestP13MET01_02_03_04_ExpositionCardinalityAndBuckets` |
| **P15-INV-23** | Passive health and metrics observation | `TestP13MET01_06_09_LiveOpsMetricsPassiveHealthAndRedaction` |
| **P15-INV-24** | Fault isolation from release binaries | `TestP13FLT01_ReleaseBinaryHasNoFaultSurface`, `TestCLISubprocessUnsupported` |
| **P15-INV-25** | Named acceptance effect (`875/425`, sum `1300`, `V`) | `TestPostAckLeaderFailureRetryExactlyOnce`, `TestP14ACC02_TwentyValidTargetTrials` |
| **P15-INV-26** | Independent fresh-write recovery measurement | `TestP14ACC02_TwentyValidTargetTrials`, `TestP14ACC04_TwentyExitGatedFreshWriteTrials` |
| **P15-INV-27** | Independent checker and negative controls | `TestP14MDL05_06_NegativeControls`, `TestP14MDL07_08_09_OverlapAmbiguityBruteForceAndBudget` |
| **P15-INV-28** | Reproducible public workflow, links, and SDK | `TestP15DOC_LinksPrivacyAndSDKIsolation`, `scripts/phase15/main.go` |
| **P15-INV-29** | Honest public scope, privacy, and archive safety | `TestP15DOC_LinksPrivacyAndSDKIsolation`, `TestP15REL_ArchiveNegativeControls` |
| **P15-INV-30** | Hard release gate blocks incomplete/`NO-GO` | `TestP15REL_ArchiveNegativeControls`, `scripts/phase15/main.go` |
