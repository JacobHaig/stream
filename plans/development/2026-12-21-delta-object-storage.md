# Delta copies on object storage, 2026-12-21

A follow-up to [copy maintenance](2026-12-21-delta-checkpoints.md),
[the nested reader](2026-12-21-delta-reader-nested.md) and
[the service tests](2026-12-19-platform-tests.md).

## What changed

The same Delta sink and source now run against MinIO and Azurite. The
S3 client already had the operations the copy needs. The ADLS client
refused writes, and Azurite lacks the DFS listing API. With
`STREAM_ADLS_BLOB_WRITES_MYLAKE=1` the client uses the Blob API for all
operations on account mylake. Without the switch it keeps the read-only
DFS path. See [setup](../../storage/adls/README.md) and
[ADR-0060](../architecture/2026/2026-12.md#adr-0060--enable-azure-blob-writes-per-account-for-delta-copies)
(Proposed). No new module or stored format.

| What the copy needs | MinIO | Azurite |
|---|---|---|
| Atomic replacement of data, snapshot and hint | PutObject | Put Blob with a whole block blob |
| One winner for a commit or checkpoint | `If-None-Match: *`, with a token to resolve a lost response | Same condition. Only 409 BlobAlreadyExists and 412 ConditionNotMet count as a conflict. A lost success may appear as a conflict |
| Complete listing in key order | ListObjectsV2 with start-after and continuation tokens | List Blobs with a prefix and opaque markers. Sort all pages in byte order |
| Delete visibility | DeleteObject, then List and Stat | Delete Blob, then List and Stat |

Both clients await each request. A data PUT finishes before the commit,
then the snapshot, checkpoint and hint follow in order. The copy reads a
contested commit back and checks its identity. It can reuse an immutable
checkpoint of the same version. Clean-up still cuts only at a checkpoint
settled in an earlier epoch. It collects the keys before deleting, so
deletes cannot move a listing's page boundary. No rename or cross-key
transaction is required.

## Tests

```sh
STREAM_SERVICES=minio,azurite STREAM_DELTA_MINIO_READERS=1 bash scripts/test-services.sh
```

- `TestServiceDeltaMinIO` and `TestServiceDeltaAzurite` each drive a local
  and a remote copy through 56 commits. Ten keys change in turn, with
  arrays, structs, maps, NULLs and empty values. The copy clock advances
  20 minutes per epoch. The test reopens the sinks, replays the remote
  epoch and compares fresh stream reads at epochs 1, 11, 21, 31, 41, 51
  and 56.
- Before version 50 the tests put 1,000 or 5,000 ignored keys in the log
  to force a second page. They check listing order, the surviving JSON
  entries 40 to 55, failed attempts to overwrite commit and checkpoint
  50, and the disappearance of expired data, JSON, checkpoint and snapshot
  objects from both List and Stat.
- Both services pass the Bucket contract including concurrent writers.
  `TestBlobClaimAfterLostResponse` checks a retry after a dropped reply
  and distinguishes a lease error from an existing object.
  `TestBlobListing` covers malformed pages and a marker with escapes.
- With the reader switch and `uv`, the harness runs
  `scripts/test-delta-readers.sh --minio` before it removes the containers.
  DuckDB 2.0.1 and delta-rs 1.7.0 (DataFusion and PyArrow) each read all
  ten final rows over S3 and matched the stream table.

On 2026-12-21 the full service run with MinIO, Azurite, Redpanda and
the outside readers passed. The DFS-only probe skipped on Azurite.
`make check` passed, including all 29 dashboard pages, the browser
walkthroughs and the race suite with the copy and engine crash tests.

## Limits

The source stream table stays local. The tests cover one writer per
copy, using a dedicated prefix. The services are emulators. AWS regions
and throttling, live ADLS hierarchical namespace permissions, DFS List
Paths and live SAS credentials remain untested. Each upload must fit in
memory and one PUT. Storage policies such as soft delete can keep billed
bytes after the object disappears from a normal listing.
