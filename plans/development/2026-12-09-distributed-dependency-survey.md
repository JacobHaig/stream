# Distributed compute: third-party dependency survey

**Goal.** stream should grow toward distributed compute: a headless coordinator that schedules work onto one to hundreds of compute nodes and scales automatically, reads cloud storage (S3, ADLS, GCS), and holds datasets and operator state larger than one machine's RAM. This survey decides, per capability, whether ADR-0015 lets in a third-party Go module, and which one. It is research only. Nothing in the repo was changed.

**Labels.** Each claim is labelled: **[measured]** (run on this machine on 2026-12-09, Go 1.27.2 windows/amd64), **[source]** (a linked page), or **[guess]** (my judgment or a size estimate).

**How the numbers were taken [measured].** For each candidate I made a throwaway module under the scratchpad, ran `go get <module>@latest`, wrote a tiny `main` that imports the package we would actually use, ran `go mod tidy`, and recorded:

- **all**: `go list -m all`, the whole module graph Go considers, including modules that only dependencies' own tests and tools need;
- **go.mod**: the `require` lines `go mod tidy` adds to *our* go.mod (direct plus indirect). This is what lands in the repo, so it is the list the owner signs off;
- **linked**: modules whose packages are compiled into the binary (`go list -deps`);
- **cgo**: `CGO_ENABLED=0 go build` for windows/amd64, linux/amd64, linux/arm64 and darwin/arm64, plus a list of packages with cgo files when cgo is on, plus a grep of the module cache for `import "C"` and `.c` files.

The harness (`measure.sh`) and the raw outputs per candidate were kept in a temporary folder on the machine that ran the survey; the counts in this document are what they produced.

---

## 1. Summary

| # | Capability | Need | Recommendation | Modules (go.mod / all) | cgo-free | License | Reason |
|---|---|---|---|---|---|---|---|
| 1 | State larger than RAM | must | **Write it ourselves**: a Z-set "spine" of sorted, immutable run files. Fallback: `go.etcd.io/bbolt` | 0 (bbolt: 2 / 15) | yes | MIT (bbolt) | A DBSP trace already is an LSM whose merge is Z-set consolidation, and immutable runs are the checkpoint. pebble fails the no-C rule. |
| 2a | Spill / exchange format | must | **Write it ourselves**: extend the ADR-0004 delta-file encoding | 0 | yes | n/a | Rows are already byte-encoded, so we only need framing. |
| 2b | Parquet (lake tables) | likely (not phase 0) | `github.com/parquet-go/parquet-go` | 10 / 19 | yes | Apache-2.0 | A Parquet reader and writer is 5-10k lines with many edge cases. Arrow is 19 / 96. |
| 3 | Compression | likely | `github.com/klauspost/compress` (zstd, s2) | 1 / 1 | yes | BSD-3 (parts Apache-2.0, MIT) | Zero dependencies. The standard library has only flate/gzip, too slow for spill and shuffle. Parquet and Kafka pull it in anyway. |
| 4a | S3 | must | **Keep the in-house client** | 0 (AWS SDK v2: 18 / 18) | yes | n/a | It works today (ADR-0014). |
| 4b | ADLS Gen2 / Azure Blob | must (if Azure) | **Write it ourselves**: Blob REST, SharedKey plus OAuth token fetch | 0 (azdatalake + azidentity: 24 / 94) | yes | n/a | The Azure SDK's azblob links **Apache Arrow**. The REST client is the same shape as `storage/s3` (~1,000 lines). |
| 4c | GCS | must (if GCP) | **Write it ourselves**: XML or JSON API plus service-account JWT | 0 (official: 47 / 105) | yes | n/a | The official client links gRPC, OpenTelemetry and the Envoy control plane. |
| 5a | Node RPC / shuffle transport | must | **Standard library** `net/http`, HTTP/2 including h2c (`http.Protocols`) | 0 | yes | BSD (Go) | Builds with zero modules. gRPC is 6 / 39 and needs codegen. |
| 5b | Message encoding | must | **Write it ourselves** (binary framing over existing row bytes); `encoding/json` or `gob` for control messages | 0 (protobuf: 1 / 3) | yes | n/a | The data plane is opaque row bytes. Protobuf adds codegen and buys nothing here. |
| 6 | Stable cross-machine hash | must | **Standard library** `hash/fnv` (FNV-1a 64) over the canonical key bytes | 0 (xxhash: 1 / 1) | yes | BSD (Go) | 30 ns per 64-byte key. Never use `maphash` for routing. |
| 7 | Coordinator HA / leader election | likely | **Write it ourselves**: a lease object with conditional puts plus epoch fencing | 0 (hashicorp/raft: 10 / 56) | yes | n/a | All three clouds support compare-and-swap on objects. The commit log is already the source of truth. |
| 8 | Autoscaling / launching workers | likely | **Write it ourselves**: a scale webhook, plus an optional hand-written call to the Kubernetes `/scale` subresource | 0 (client-go: 46 / 77) | yes | n/a | client-go is a framework. Scaling is one authenticated PATCH. |
| 9a | Kafka source | likely (connector) | `github.com/twmb/franz-go` | 4 / 4 | yes | BSD-3 | The wire protocol is big. Its tree is tiny and shares compress and lz4 with Parquet. |
| 9b | Postgres CDC | likely (connector) | `github.com/jackc/pgx/v5` + `github.com/jackc/pglogrepl` | 6 / 19 | yes | MIT | The Postgres wire protocol, auth (SCRAM) and pgoutput decoding are a lot to write. pglogrepl has no tagged release. |

The modules column shows our go.mod lines / `go list -m all`, **[measured]**. Every candidate built with `CGO_ENABLED=0` on all four targets **[measured]**. That alone does not prove "no C" in the ADR-0015 sense: pebble builds without cgo but compiles C whenever cgo is on. See section 4.

**Bottom line [guess, from the measured trees].** Phase 0 needs **zero or one** module. The full distributed design needs **one to four** modules plus connectors. Each large framework measured (Azure SDK, GCS client, client-go, gRPC, pebble, Arrow, raft) can be replaced by a few hundred to a few thousand lines of our own code, in areas where we already have a working pattern (`storage/s3`).

---

## 2. Per capability

### 2.1 Disk-backed state store (state larger than RAM)

**Today [measured, by reading].** Operator state (AUTO CDC maps, join indexes, aggregates) lives in Go maps. Each node checkpoints it as a snapshot plus deltas listed in a per-epoch manifest (`engine/state.go`, ADR-0006, ADR-0009).

**What the store must do [guess].** It needs ordered keys for range scans: join probe by key, aggregate by group, CDC by primary key. It must absorb heavy writes from each epoch's delta, take a cheap consistent snapshot at each checkpoint, and upload that snapshot to object storage. It needs no transactions across epochs and no WAL of its own, because recovery is "last checkpoint plus replay from the offset log" (ADR-0003).

| Option | go.mod / all / linked | cgo | License, last release | Notes |
|---|---|---|---|---|
| **Write ourselves: Z-set spine** | 0 | none | n/a | Sorted, consolidated run files of `(key, row, weight)`, merged in levels. Merging is Z-set addition, and rows with weight 0 drop out. Each run is immutable, so a checkpoint is "the manifest lists these runs", and runs upload as-is. Feldera (DBSP's reference) and Differential Dataflow both use this design. |
| `go.etcd.io/bbolt` | 2 / 15 / 2 (bbolt, x/sys) | none **[measured]** | MIT, v1.5.1, 2026-12-07 **[measured]** | A B+tree with mmap and a single writer. `Tx.WriteTo` streams a consistent snapshot, which suits checkpoints. It is weak at write-heavy random updates, and the file never shrinks without a compaction copy **[guess, known bbolt behaviour]**. The 13 extra modules in `all` (cobra, testify, x/tools...) come from bbolt's own CLI and tests and are not linked **[measured]**. |
| `github.com/dgraph-io/badger/v4` | 14 / 32 / 13 | none **[measured]** | Apache-2.0, v4.9.6, 2026-08-05 **[measured]** | A WiscKey LSM. It links OpenTelemetry (4 modules), flatbuffers, protobuf and ristretto **[measured]**. Maintainers moved to Hypermode, and it is still released ([source](https://discuss.dgraph.io/t/github-repo-migration/19690)). |
| `github.com/cockroachdb/pebble/v2` | 31 / 134 / 30 | **C when cgo is on** **[measured]** | BSD-3, v2.1.7, 2026-08-24 | `internal/compression/zstd_cgo.go` is `//go:build cgo && !pebblegozstd` and imports `github.com/DataDog/zstd`, which carries 40 `.c` files. `internal/manual` is C malloc. It links sentry-go, prometheus, gogo/protobuf and golang/protobuf **[measured]**. **It fails ADR-0015.** |
| pebble v1 | 27 / 126 / 25 | C when cgo is on | BSD-3, v1.1.5, 2025-04-01 | Same problem. Older line. |
| `github.com/nutsdb/nutsdb` | 9 / 18 / 9 | none | Apache-2.0, v1.2.0 | A Bitcask-style store whose key index lives in memory **[guess, from its design docs]**, so keys must fit in RAM. That misses the point. |
| `github.com/akrylysov/pogreb` | 1 / 1 / 1 | none | Apache-2.0, v0.10.2, **2023-12-10** | A hash index with no range scans and no recent release. Not suitable. |

**Writing it ourselves [guess].** Run writer and reader with a sparse key index and per-block compression: ~800 lines. Merger and level policy: ~600. Block cache bounded by memory: ~300. A state adapter for join, aggregate and CDC operators: ~800. Total about 2.5-3.5k lines plus tests. **Risk** comes from compaction scheduling and from tail latency during merges. Crash safety is easy because runs are immutable and the manifest is written last, which is the pattern ADR-0009 already uses. A general KV store would also make us map Z-set state onto its key model and still write the checkpoint upload around it.

**Recommendation.** Write the spine ourselves, in the core and standard library only, as ADR-0015 requires. If the owner wants a module instead, **bbolt** is the only candidate that is small (2 linked modules), C-free and MIT. Badger is acceptable on cgo but drags in OpenTelemetry. Pebble is out.

### 2.2 Spill and exchange format; Parquet

**Spill and exchange.** Rows already carry a canonical byte encoding (`row.Row.enc`), and ADR-0004 defines delta files. A spill or shuffle frame is `[len][row bytes][weight varint]` blocks with an optional compression byte and a CRC32C (`hash/crc32` Castagnoli, standard library). **[guess]** About 300-500 lines. No module needed.

**Parquet**, needed only to read and write external lake tables:

| Option | go.mod / all / linked | cgo | License | Notes |
|---|---|---|---|---|
| `github.com/parquet-go/parquet-go` | 10 / 19 / 10 | none **[measured]** | Apache-2.0, v0.33.1, 2026-12-08 | Links andybalholm/brotli, google/uuid, klauspost/compress, parquet-go/bitpack, parquet-go/jsonlite, pierrec/lz4, **twpayne/go-geom** (geospatial types), x/sys and protobuf **[measured]**. Still pre-1.0. |
| `github.com/apache/arrow-go/v18` (parquet + pqarrow) | 19 / **96** / 19 | none in the linked set; the module itself carries cgo packages (`arrow/cdata`, `memory/mallocator`) and 17 `.c` files **[measured]** | Apache-2.0, v18.9.0 | Links gRPC, thrift, flatbuffers, goccy/go-json and x/exp. Binary is 44 MB against 17 MB for parquet-go **[measured]**. Too big. |
| `github.com/apache/iceberg-go` (`table`) | 46 / **200** / 44 | none on 3 targets (the darwin build ran out of disk, not retried) | Apache-2.0, v0.8.0 | Brings Arrow, substrait, antlr, OpenTelemetry and gRPC. A framework. |
| Write ourselves | 0 | none | n/a | Thrift compact metadata, the plain, RLE/bit-packed, dictionary and delta encodings, nested definition and repetition levels, and codecs. **[guess]** 6-10k lines with high risk: format variants from Spark, Trino and DuckDB writers. |

**Recommendation.** parquet-go, when Parquet I/O is scheduled, and not in phase 0. Its go-geom and brotli dependencies are the price of its root package.

### 2.3 Compression

| Option | go.mod / all | cgo | License, last release | Notes |
|---|---|---|---|---|
| stdlib `compress/flate`, `gzip`, `zlib`, `lzw` | 0 | none | BSD | No zstd, LZ4 or Snappy. Deflate is several times slower than zstd or s2 at a similar ratio **[guess, widely published]**. |
| `github.com/klauspost/compress` | **1 / 1** | none **[measured]**, assembly with pure-Go fallbacks | BSD-3 with Apache-2.0 and MIT sections in LICENSE **[measured]**, v1.20.5, 2026-11-19 | zstd, s2, snappy and gzip. **Zero** dependencies. parquet-go, franz-go, badger, pebble and minio all link it anyway **[measured]**. |
| `github.com/pierrec/lz4/v4` | 1 / 1 | none | BSD-3, v4.1.35, 2026-12-02 | Needed only for LZ4 interop (Kafka, Parquet), and both bring it in themselves. |
| `github.com/golang/snappy` | 1 / 1 | none | BSD-3, v1.0.0, **2023-12-25** | Little activity. klauspost/compress/snappy replaces it. |

**Writing it ourselves.** A zstd decoder alone is ~5k lines of tricky code **[guess]**. Don't.
**Recommendation.** `klauspost/compress`. s2 for spill and shuffle (speed), zstd for checkpoints and cold runs (ratio).

### 2.4 Cloud storage clients

**S3.** The in-house client (`storage/s3`, ~990 non-test lines **[measured]**) stays. For comparison, AWS SDK v2 `s3`+`config` is 18 / 18 / 18 **[measured]**, and minio-go is 19 linked but **230** in `go list -m all` **[measured]**.

**ADLS Gen2 / Azure Blob:**

| Option | go.mod / all / linked | Notes |
|---|---|---|
| `sdk/storage/azdatalake` + `azidentity` | 24 / 94 / 24 | Links **apache/arrow-go/v18**, MSAL, golang-jwt, pkg/browser, x/crypto **[measured]**. |
| `sdk/storage/azblob` alone | 15 / 89 / 15 | **Links Arrow**: `azblob` → `azblob/container` → `azblob/internal/arrow` → `arrow-go/v18/arrow` (`go mod why`, **[measured]**). |
| `sdk/azidentity` alone | 13 / 26 / 13 | MSAL, jwt, uuid, godebug, pkg/browser, x/crypto, x/net, x/sync, x/text **[measured]**. |
| `sdk/azcore` alone | 2 / 14 / 2 | Small, but it is only the HTTP pipeline. We would still write every storage call. |
| Write ourselves | 0 | Blob REST: Put Blob, Put Block plus Put Block List for large objects, Get with Range, List Blobs, Delete, and `If-Match`/`If-None-Match` conditional headers. SharedKey signing is an HMAC-SHA256 over a canonical string, similar in size to `storage/s3/sign.go` (189 lines). OAuth covers client-credentials POST to Entra ID, the managed-identity IMDS GET and the workload-identity federated token file, about 100 lines each. **[guess]** ~1,000-1,300 lines in total, the same shape as `storage/s3`. ADLS Gen2 (hierarchical namespace) accounts also serve the Blob endpoint. Use the `dfs` endpoint only if we need atomic directory rename, and the commit-log design does not **[guess]**. |

Licenses: MIT for the SDK packages **[measured]**. cgo: none **[measured]**.

**GCS:**

| Option | go.mod / all / linked | Notes |
|---|---|---|
| `cloud.google.com/go/storage` | 47 / 105 / 46 | Links gRPC, nine OpenTelemetry modules, envoy go-control-plane, cncf/xds, spiffe, s2a-go, google.golang.org/api and cel.dev/expr. Binary 50 MB **[measured]**. A framework. |
| Write ourselves | 0 | The JSON API (`storage.googleapis.com/storage/v1` and `/upload`) with `ifGenerationMatch` preconditions. Auth is either a service-account JWT signed with `crypto/rsa` (RS256) and exchanged for a token, or the metadata server on GCE/GKE. **[guess]** ~800-1,000 lines. GCS's XML API also accepts SigV4 with HMAC keys, so the existing S3 client may cover GCS with HMAC credentials and almost no new code **[guess, unverified; prototype first]**. |

**Recommendation.** Write the Azure and GCS clients ourselves, behind the existing `storage` abstraction, reusing the S3 client's tests (`storage/storagetest`).

### 2.5 Node-to-node RPC and streaming shuffle

| Option | go.mod / all / linked | Notes |
|---|---|---|
| **stdlib `net/http` + HTTP/2** | 0 | `http.Protocols.SetUnencryptedHTTP2(true)` gives h2c on server and client with **zero** modules **[measured: builds, 0 modules]**. HTTP/2 gives multiplexed streams and per-stream flow control (backpressure for shuffle). TLS comes from `crypto/tls`. |
| stdlib `net/rpc` | 0 | Frozen, gob-only, no streaming, no context **[source: package docs say it is frozen]**. Not suitable. |
| `google.golang.org/grpc` | 6 / 39 / 6 | Links x/net, x/sys, x/text, genproto rpc, protobuf **[measured]**. Apache-2.0, v1.85.0. Needs protoc codegen in the build. |
| `connectrpc.com/connect` | 2 / 4 / 2 | connect plus protobuf **[measured]**. Apache-2.0, v1.21.1. Small, but still protobuf codegen (buf or protoc). |
| `storj.io/drpc` | 2 / 4 / 2 | drpc plus zeebo/errs **[measured]**. MIT. Usually used with protobuf messages. |
| `google.golang.org/protobuf` | 1 / 3 / 1 | BSD-3, v1.36.12 **[measured]**. Only worth it with one of the above. |
| `encoding/gob` | 0 | Fine for Go-to-Go control messages. Self-describing and slower **[guess]**. `encoding/json` is the simpler choice for low-rate control. |

**Writing it ourselves [guess].** Control plane: JSON over HTTP, ~400 lines, in the same style as the ADR-0010 embedded API. Data plane: one long-lived HTTP/2 POST per (producer, consumer, epoch) carrying the spill frames from 2.2, ~600-1,000 lines, plus retry and dedupe by (epoch, partition, sequence). Exactly-once then comes from epochs (ADR-0003), not from the transport.

**Recommendation.** Standard library. gRPC is the only candidate with real ecosystem value, and its value lies in polyglot clients we don't need.

### 2.6 Stable cross-machine hashing

**Finding [measured].** `hash/maphash` appears in `zset/zset.go` (`consolidateStrings` and `consolidateParallel`, with a fresh `maphash.MakeSeed()` per call) and in the public `row.Row.Hash(seed)` and `row.Value.Hash(seed)`. Nothing routes keys across processes with it today. The in-process uses are correct, and the output does not depend on the seed, because order comes from batch position. **Risk.** `row.Hash` is exported, and its name invites someone to use it for partitioning. A seed can't be fixed across processes (`MakeSeed` is random, and there is no constructor from bytes). `Value.Hash` uses `maphash.Comparable`, which hashes the in-memory representation.

**Speed [measured on Core Ultra 9 285K, `go test -bench`, ns per hash].**

| Key size | fnv64a (stdlib) | crc64 ECMA (stdlib) | maphash (stdlib, not stable) | cespare/xxhash | zeebo/xxh3 |
|---|---|---|---|---|---|
| 16 B | 5.2 | 11.8 | 2.5 | 2.6 | 1.5 |
| 64 B | 29.7 | 21.5 | 2.7 | 5.7 | 2.5 |
| 1 KiB | 749 | 342 | 51 | 43 | 15 |

**Explaining the number [guess].** At 64-byte keys FNV costs ~30 ns a row, so a million-row epoch spends ~30 ms hashing. The same rows then cross a network at roughly 1 GB/s, ~64 ms for 64 MB. Hashing is not the limit at shuffle time. If profiles later show it, a hand-written XXH64 (public spec, test vectors, ~150 lines) closes the gap with no module.

| Option | go.mod | License | Notes |
|---|---|---|---|
| `hash/fnv` | 0 | BSD | Stable by specification. |
| `hash/crc64`, `hash/crc32` | 0 | BSD | Stable. crc32 Castagnoli is hardware-accelerated and fits checksums better than routing. |
| `github.com/cespare/xxhash/v2` | 1 | MIT, v2.3.0, 2024-04-04 | No dependencies. |
| `github.com/zeebo/xxh3` | 2 (+x/sys) | BSD-2, v1.2.0 | Fastest. |

**Recommendation.** FNV-1a 64 over the canonical key encoding, mapped to a fixed number of key groups (Flink-style, e.g. 4,096 or 32,768). Key groups map to nodes, so rescaling moves whole key groups and their state runs. Add a separate `row` function named for partitioning, so the name says it is stable across machines.

### 2.7 Coordinator HA, membership, leader election

| Option | go.mod / all / linked | License | Notes |
|---|---|---|---|
| **Leases on object storage** | 0 | n/a | Create-only (`If-None-Match: *`) and compare-and-swap (`If-Match: <etag>`) are supported by S3 since Nov 2024 ([AWS](https://aws.amazon.com/about-aws/whats-new/2024/11/amazon-s3-functionality-conditional-writes), [docs](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)). Azure Blob has the same `If-Match`/`If-None-Match` headers plus native blob leases, and GCS has `ifGenerationMatch` **[guess: from the providers' docs, not re-fetched this session]**. The pattern is described by [Morling](https://morling.dev/blog/leader-election-with-s3-conditional-writes). The lease must carry a monotonic **epoch number used as a fencing token**: the commit-log write for an epoch is itself conditional, so a stale coordinator can't commit ([source](https://morling.dev/blog/leader-election-with-s3-conditional-writes)). |
| `github.com/hashicorp/raft` | 10 / 56 / 9 | **MPL-2.0** | Links go-hclog, fatih/color, mattn/go-isatty, go-colorable, go-metrics, go-msgpack/v2, golang-lru, go-immutable-radix **[measured]**. Needs a log store as well. |
| hashicorp/raft + `raft-boltdb/v2` | 13 / 66 / 13 | MPL-2.0 | **Links `github.com/boltdb/bolt`** as well as bbolt **[measured]**. boltdb/bolt is the original, unmaintained Bolt **[guess: its README declares it archived; not re-checked]**. |
| `go.etcd.io/raft/v3` | 2 / 9 / 2 | Apache-2.0, v3.7.0 | Small (raft plus protobuf) **[measured]**, but it is only the algorithm. We would write transport, storage and snapshots ourselves **[source: the etcd/raft README describes this minimal design]**. |
| `go.etcd.io/etcd/client/v3` (external etcd) | 16 / 77 / 15 | Apache-2.0 | Links gRPC, grpc-gateway, zap **[measured]**. And it needs an etcd cluster to run. |
| `github.com/hashicorp/memberlist` | 13 / 77 / 11 | MPL-2.0 | SWIM gossip. Links miekg/dns, go-sockaddr, go-metrics **[measured]**. Pointless with a coordinator: workers heartbeat to it. |

**Writing it ourselves [guess].** Lease acquire, renew and expire over the storage interface: ~300 lines, plus a conditional-put method on each backend if the storage abstraction lacks one, plus fencing in the commit path. Worker membership is heartbeats over the HTTP control plane, ~200 lines.
**Recommendation.** No dependency. Raft only makes sense if the coordinator must hold state that is not already in object storage, and in this design it isn't.

### 2.8 Autoscaling and launching workers

| Option | go.mod / all / linked | Notes |
|---|---|---|
| `k8s.io/client-go` (`kubernetes`, `rest`) | **46** / 77 / 46 | Links k8s.io/api, apimachinery, kube-openapi, 13 go-openapi/swag modules, json-iterator, modern-go/reflect2, cbor, yaml v2 and v3, gnostic, oauth2 and more. Binary 38 MB **[measured]**. Apache-2.0. A framework. |
| **Plain HTTP hook** | 0 | The coordinator POSTs `{"workers": N}` to a configured URL, and a KEDA, cluster-autoscaler or user script acts on it. ~100 lines **[guess]**. |
| **Hand-written Kubernetes call** | 0 | In-cluster: read `/var/run/secrets/kubernetes.io/serviceaccount/{token,ca.crt}`, then `PATCH /apis/apps/v1/namespaces/{ns}/statefulsets/{name}/scale` with `encoding/json`. ~200 lines **[guess]**. |
| Cloud VM APIs (EC2 Auto Scaling, Azure VMSS, GCE MIG) | 0 | One signed "set desired capacity" call each. SigV4 already exists, and the Azure and GCS auth from 2.4 is reusable. ~150 lines each **[guess]**. |

**Recommendation.** Ship the webhook first, then the hand-written Kubernetes `/scale` call. Never client-go.

### 2.9 Source connectors (brief)

- **Kafka: `github.com/twmb/franz-go`** (`pkg/kgo`). 4 / 4 / 4: franz-go, franz-go/pkg/kmsg, klauspost/compress, pierrec/lz4 **[measured]**. BSD-3, v1.22.4, 2026-12-02 **[measured]**. No cgo **[measured]**. The Kafka protocol (groups, transactions, KIP-848) is far too large to write ourselves **[guess]**. Recommended when a Kafka source is scheduled.
- **Postgres logical replication: `github.com/jackc/pglogrepl` + `github.com/jackc/pgx/v5`** (`pgconn`). 6 / 19 / 6: pgx, pgio, pgpassfile, pgservicefile, pglogrepl, x/text **[measured]**. MIT **[measured]**. pgx's only `.c` file is a test fixture under `testsetup/` and is not built **[measured]**. **pglogrepl has no tagged release**; the latest is the pseudo-version `v0.0.0-20261204222550-53adf47f3b05` **[measured]**. Writing it ourselves means the startup and SCRAM auth, the replication sub-protocol and pgoutput decoding, ~2-3k lines **[guess]**. A middle path is to keep pgx for the wire and write the ~600-line pgoutput decoder ourselves **[guess]**.

---

## 3. Sign-off sets

### Phase 0: state larger than RAM on one machine

| Choice | Modules the owner signs (as they appear in go.mod) |
|---|---|
| **Recommended**: spine written ourselves, s2/zstd for runs | `github.com/klauspost/compress` (**1 module, nothing else**) |
| Minimal: spine with stdlib `compress/flate` or no compression | **none** |
| Fallback if a KV store is preferred | `go.etcd.io/bbolt`, `golang.org/x/sys`, plus `github.com/klauspost/compress` if compression is wanted (**3 modules**) |

Each module in a row's go.mod list is also everything that row links **[measured]**. `go list -m all` for bbolt shows 13 more (cobra, pflag, mousetrap, testify, go-spew, go-difflib, yaml.v3, gofail, go-moremath, x/mod, x/perf, x/sync, x/tools). They come from bbolt's own CLI and tests, appear in go.sum only, and are not compiled in **[measured]**.

### Full distributed design

| Area | Modules |
|---|---|
| Core distribution (state, spill, shuffle, hashing, RPC, HA, autoscale, S3/ADLS/GCS) | `github.com/klauspost/compress` |
| + Parquet lake tables | `github.com/parquet-go/parquet-go`, `github.com/parquet-go/bitpack`, `github.com/parquet-go/jsonlite`, `github.com/andybalholm/brotli`, `github.com/google/uuid`, `github.com/pierrec/lz4/v4`, `github.com/twpayne/go-geom`, `golang.org/x/sys`, `google.golang.org/protobuf` (plus klauspost/compress above) |
| + Kafka source | `github.com/twmb/franz-go`, `github.com/twmb/franz-go/pkg/kmsg` (shares compress and lz4) |
| + Postgres CDC source | `github.com/jackc/pgx/v5`, `github.com/jackc/pgio`, `github.com/jackc/pgpassfile`, `github.com/jackc/pgservicefile`, `github.com/jackc/pglogrepl`, `golang.org/x/text` |

**Union**: 18 distinct modules if every optional row is taken. Without the connectors it is **10**, and the core alone is **1** **[measured: union of the go.mod lists]**. Every one of them is cgo-free on all four targets **[measured]**.

---

## 4. Red flags

1. **pebble (v1 and v2) brings C.** With cgo on (the default on Linux and macOS when a C compiler is present), it compiles `github.com/DataDog/zstd` (40 `.c` files) and C malloc in `internal/manual` **[measured]**. It builds with `CGO_ENABLED=0` or the `pebblegozstd` tag, but ADR-0015 forbids C *anywhere in the tree*. The tree is also 134 modules, including sentry-go and prometheus **[measured]**.
2. **The Azure SDK storage packages link Apache Arrow.** The azblob root package reaches `arrow-go/v18/arrow` through `container` → `internal/arrow` **[measured, `go mod why`]**. azdatalake inherits it. That makes Arrow a hidden framework inside the Azure SDK.
3. **The GCS client is a framework.** 47 go.mod lines and 105 modules, including gRPC, OpenTelemetry, Envoy, SPIFFE and CEL **[measured]**.
4. **client-go**: 46 linked modules and a 38 MB binary **[measured]**.
5. **minio-go**: 230 modules in `go list -m all` **[measured]**. It has cgo files (`rdma*.go`) behind the `rdma` build tag, so they are off by default **[measured]**.
6. **arrow-go** and **iceberg-go** are big: 96 and 200 modules **[measured]**. arrow-go carries cgo packages (`arrow/cdata`, `memory/mallocator`, `memory/internal/cgoalloc`) that our imports didn't reach **[measured]**. A future import could.
7. **raft-boltdb/v2 links the unmaintained `github.com/boltdb/bolt`** **[measured link; maintenance status is a guess]**.
8. **Licenses.** hashicorp/raft and memberlist are **MPL-2.0** (file-level copyleft: modified files must stay MPL) **[measured]**. Everything recommended is MIT, BSD or Apache-2.0 **[measured]**. klauspost/compress's LICENSE bundles Apache-2.0 and MIT sections alongside BSD-3 **[measured]**, so cite all three in a notice.
9. **Maintenance.** golang/snappy's last release is 2023-12-25 and pogreb's is 2023-12-10 **[measured]**. pglogrepl has no tagged release at all **[measured]**. parquet-go is pre-1.0 (v0.33.1) **[measured]**.
10. **`hash/maphash` in the core.** `row.Row.Hash` and `row.Value.Hash` are exported and seed-dependent. They are safe today but a trap for partitioning (see 2.6) **[measured, by reading]**.
11. **`go list -m all` overstates trees.** It includes dependencies' test and tool modules: bbolt shows 15 but links 2, and minio shows 230 but links 19. The sign-off list should be our go.mod after `go mod tidy`, with `go list -m all` attached for completeness.

---

## 5. Appendix: `go list -m all` per recommended module

Each list is the raw output; the first line (`x`) is the throwaway main module. The lists for every other candidate are in `depsurvey/out/<name>.mods` under the scratchpad folder.


### github.com/klauspost/compress

Linked into the binary: github.com/klauspost/compress 

```
x
github.com/klauspost/compress v1.20.5
```

### go.etcd.io/bbolt (fallback)

Linked into the binary: go.etcd.io/bbolt golang.org/x/sys 

```
x
github.com/aclements/go-moremath v0.0.0-20210112150236-f10218a38794
github.com/davecgh/go-spew v1.1.1
github.com/inconshreveable/mousetrap v1.1.0
github.com/pmezard/go-difflib v1.0.0
github.com/spf13/cobra v1.10.2
github.com/spf13/pflag v1.0.10
github.com/stretchr/testify v1.11.1
go.etcd.io/bbolt v1.5.1
go.etcd.io/gofail v0.2.0
golang.org/x/mod v0.27.0
golang.org/x/perf v0.0.0-20250813145418-2f7363a06fe1
golang.org/x/sync v0.20.0
golang.org/x/sys v0.45.0
golang.org/x/tools v0.36.0
gopkg.in/yaml.v3 v3.0.1
```

### github.com/parquet-go/parquet-go

Linked into the binary: github.com/andybalholm/brotli github.com/google/uuid github.com/klauspost/compress github.com/parquet-go/bitpack github.com/parquet-go/jsonlite github.com/parquet-go/parquet-go github.com/pierrec/lz4/v4 github.com/twpayne/go-geom golang.org/x/sys google.golang.org/protobuf 

```
x
github.com/DATA-DOG/go-sqlmock v1.5.2
github.com/alecthomas/assert/v2 v2.10.0
github.com/alecthomas/repr v0.4.0
github.com/andybalholm/brotli v1.3.0
github.com/golang/protobuf v1.5.0
github.com/google/go-cmp v0.7.0
github.com/google/uuid v1.6.0
github.com/hexops/gotextdiff v1.0.3
github.com/klauspost/compress v1.20.5
github.com/lib/pq v1.10.9
github.com/parquet-go/bitpack v1.1.1
github.com/parquet-go/jsonlite v1.5.7
github.com/parquet-go/parquet-go v0.33.1
github.com/pierrec/lz4/v4 v4.1.35
github.com/twpayne/go-geom v1.6.1
github.com/twpayne/go-kml/v3 v3.2.1
github.com/xyproto/randomstring v1.0.5
golang.org/x/sys v0.48.0
google.golang.org/protobuf v1.36.12
```

### github.com/twmb/franz-go

Linked into the binary: github.com/klauspost/compress github.com/pierrec/lz4/v4 github.com/twmb/franz-go github.com/twmb/franz-go/pkg/kmsg 

```
x
github.com/klauspost/compress v1.20.5
github.com/pierrec/lz4/v4 v4.1.34
github.com/twmb/franz-go v1.22.4
github.com/twmb/franz-go/pkg/kmsg v1.15.2
```

### github.com/jackc/pglogrepl + github.com/jackc/pgx/v5

Linked into the binary: github.com/jackc/pgio github.com/jackc/pglogrepl github.com/jackc/pgpassfile github.com/jackc/pgservicefile github.com/jackc/pgx/v5 golang.org/x/text 

```
x
github.com/davecgh/go-spew v1.1.1
github.com/jackc/pgio v1.0.0
github.com/jackc/pglogrepl v0.0.0-20261204222550-53adf47f3b05
github.com/jackc/pgpassfile v1.0.0
github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761
github.com/jackc/pgx/v5 v5.13.0
github.com/jackc/puddle/v2 v2.2.3
github.com/kr/pretty v0.3.0
github.com/kr/text v0.2.0
github.com/pmezard/go-difflib v1.0.0
github.com/rogpeppe/go-internal v1.12.0
github.com/stretchr/objx v0.1.0
github.com/stretchr/testify v1.11.1
golang.org/x/mod v0.38.0
golang.org/x/sync v0.22.0
golang.org/x/text v0.41.0
golang.org/x/tools v0.48.0
gopkg.in/check.v1 v1.0.0-20201130134442-10cb98267c6c
gopkg.in/yaml.v3 v3.0.1
```
