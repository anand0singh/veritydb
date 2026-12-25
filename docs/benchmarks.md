# VerityDB Benchmark & Storage Report (Baseline `2c89920`)

- **Campaign:** `20261225T003209Z-506` (`VERITYDB_PHASE14_BENCH_FULL=1`, **uninstrumented**, strictly separate from `-race`)
- **Environment:** `linux/amd64`, `Linux 6.18.33.2-microsoft-standard-WSL2`, `Intel Core i5-10300H` (8 logical CPUs), `7.7Gi` RAM, `/dev/sdd ext4`, `go1.27.1`, `CGO_ENABLED=1`
- **Durability Settings:** All distributed benchmarks run with real 3-voter Raft quorum, synchronous writes, `VDBAPP01` epoch `8`, full history/session retention, and fresh logged-barrier `LINEARIZABLE` reads. Zero unsafe sync-disabled rows are included.
- **Methodology:** Closed-loop workers with distinct logical client IDs (`warmup=3s`, `measure=8s`). Primary throughput is unique validated successful logical operations per second inside the measurement window. Percentiles computed from raw integer-nanosecond JSONL samples (`artifacts/phase-14/2c89920/20261225T003209Z-506/benchmarks/raw_samples.jsonl`) via midpoint median and nearest-rank `p95 = x[ceil(0.95*n)-1]`.
- **Container rows:** **`BLOCKED`** (no Docker Engine installed; never pooled with native rows).

## 1. Local Durable WAL Baseline (`local_baseline.json`, Single Node — NOT Replicated)

| Workload | Samples | Min (ms) | Median (ms) | p95 (ms) | Max (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `local_wal_batch_1` | 200 | 0.0027 | 0.0079 | 0.0201 | 0.0440 |
| `local_wal_batch_8` | 200 | 0.0121 | 0.0369 | 0.0864 | 0.4783 |

*Note: Sub-50 µs local WAL latency reflects virtualized WSL2 `ext4` disk sync semantics on this laptop. Bare-metal NVMe/HDD physical `fsync` latency will be higher. Do not compare single-node local WAL directly to 3-node quorum replication.*

## 2. Three-Node Replicated Durable Matrix (`distributed_matrix.json`, `0` Timeouts / `0` Failures)

| Workload | TPS | Unique OK | Min (ms) | Median (ms) | p95 (ms) | Max (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `3node_writes_c1` | 445.2 | 3,563 | 0.885 | 1.899 | 4.431 | 8.978 |
| `3node_writes_c4` | 555.8 | 4,447 | 1.524 | 6.884 | 11.310 | 17.301 |
| `3node_writes_c16` | 708.5 | 5,685 | 6.977 | 22.241 | 29.926 | 43.561 |
| `3node_batch_2` (c=1) | 425.8 | 3,407 | 1.316 | 2.022 | 4.257 | 7.087 |
| `3node_batch_8` (c=1) | 375.5 | 3,004 | 1.433 | 2.273 | 4.941 | 14.477 |
| `3node_batch_32` (c=1) | 260.0 | 2,080 | 1.931 | 3.224 | 7.527 | 13.167 |
| `3node_val_8B` (c=1) | 501.3 | 4,011 | 1.241 | 1.705 | 3.759 | 9.032 |
| `3node_val_1024B` (c=1) | 495.2 | 3,962 | 1.320 | 1.779 | 3.490 | 18.326 |
| `3node_val_4096B` (c=1) | 472.6 | 3,782 | 1.401 | 1.929 | 3.291 | 9.233 |
| `read_linearizable_1key` (c=4) | 1,180.1 | 9,452 | 1.036 | 2.867 | 6.850 | 14.230 |
| `read_local_1key` (c=4) | 9,461.1 | 75,693 | 0.155 | 0.374 | 0.713 | 10.763 |
| `read_at_version_1key` (c=4) | 9,613.6 | 76,914 | 0.164 | 0.372 | 0.685 | 14.093 |
| `read_linearizable_16keys` (c=1) | 573.8 | 4,591 | 1.229 | 1.626 | 2.506 | 7.098 |
| `read_linearizable_64keys` (c=1) | 423.5 | 3,388 | 1.625 | 2.221 | 3.347 | 6.748 |
| `read_linearizable_256keys` (c=1) | 226.9 | 1,816 | 3.316 | 4.330 | 5.618 | 9.023 |

## 3. Observed Cost Drivers & Snapshot Metrics

- **Logged barrier overhead (`c=4`):** `LINEARIZABLE` reads (`1,180.1 TPS`, `p50 2.87 ms`) are `~8×` slower than `LOCAL` (`9,461.1 TPS`, `p50 0.37 ms`) and `AT_VERSION` (`9,613.6 TPS`, `p50 0.37 ms`) because each strong read commits and applies a fresh majority no-op entry rather than relying on clock leases or ReadIndex.
- **Snapshot encode/decode (`snapshot_metrics.json`):** `250` entries (`session_records=250`), image `76,052` bytes, `encode=1.39 ms`, `decode_validate=1.91 ms`, SHA-256 `ae4f90aac6703b029b61a28fcc9eabe428ae4126fac60667b57c43ad993881fb`. *(Audit note: `EncodeCombinedTo` does not set `HistoryRecordCount` on its return summary; `DecodeAndBuild.Summary` computes it.)*
- **Matrix scope limitations:** Single-pass `8s` measurement windows at `c=1,4,16`. Concurrency `c=64`, 3-repeat multi-run dispersion, dedicated slow-follower TPS delta, and container benchmark rows were not executed in this pass.
