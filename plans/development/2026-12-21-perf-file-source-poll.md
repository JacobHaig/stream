# Polling a file source between updates

**2026-12-21, measured December 22.** On a flat local folder of 1,000 files,
one idle poll used 15 µs of process CPU, down from 4.25 ms. With 100 ms
of polling after each 10,000-row update the running engine used 80 ms of
CPU per cycle, down from 130 ms. The CPU ranges from publication to
commit alone overlap. The 25 ms wall target remains open.

## What changed

A complete listing that leaves nothing settling already proves the new
offset covers the folder. Both sources check that offset and revision
before decoding JSON. The rows source also keeps the two decoded endpoints
for schema checks, reads and lineage.

Local storage withholds revisions for two seconds after a directory
change. During that gap a flat local folder on macOS or Linux can use
kqueue or inotify. The source arms it before listing. A directory event,
replacement, error or the usual 30-second expiry forces another check.
An existing visible subfolder or symlink rules this out. Partition seals
and ranged listings still need their storage tokens. The process allows
64 watches, two descriptors each. Without a watch or revision the source
lists. Changes to a flat folder still cost a full listing and in-place
changes can still take 30 seconds to surface.

A remote writer can change a directory without sending this host an
event. The watch requires a local or memory drive according to
`internal/drive.KindAt`, which reads the macOS file system name or Linux
type number from `statfs`. Network shares and unknown drives get no
watch. Storage withholds revisions on network shares but can give one
on FUSE, which it classifies as unknown. The file source now rejects
such FUSE tokens for both idle polls and partition seals. It asks storage
to list on every poll. Storage and the mount can still cache entries.

The two-second watermark guard kept every rapid arrival in JSON. With
checkpoint storage the source now folds earlier files into the existing
exact read set when the recent list would pass eight entries. The list
then holds just the new epoch, however large, so crash replay can name
it. A listing cut short during compaction marks the offset partial. Until
a complete scan restores the summary the source checks exact keys. This
can load the full set, as can a removal or summary mismatch. The offset
also names up to three segments per level of the four-way merge. The
keys themselves still take space on disk. A standalone source without
checkpoint storage keeps the guard and has no such size bound.

Version 1 reads the previous watermark exactly. It has the same fields
and never needed the partial flag. The next advance writes the version.
Unknown versions and pre-watermark offsets require a full refresh.

## Evidence

Five alternating runs per side against `8691b7b0` under `bench.lock` on
macOS arm64, Go 1.27.4, `GOMAXPROCS=8 GOMEMLIMIT=3GiB`. Each cell is the
median [min–max] of run means in ms. CPU is getrusage user plus system.
Wall time is **under load, not a claim**.

| Work | CPU before | CPU after | Wall before | Wall after |
| --- | ---: | ---: | ---: | ---: |
| Idle, 100 files | .454 [.399–.620] | .006 [.004–.015] | .420 [.374–.590] | .017 [.014–.023] |
| Idle, 1,000 files | 4.25 [3.54–7.03] | .015 [.008–.023] | 3.89 [3.23–8.01] | .025 [.019–.030] |
| Warm, 100 files | 63.74 [49.79–73.80] | 65.94 [49.67–81.10] | 40.90 [32.89–51.86] | 40.94 [32.10–68.52] |
| Source including decode and read | 18.11 [15.33–20.15] | 17.78 [15.23–20.27] | 4.91 [3.75–6.41] | 3.79 [3.27–10.38] |
| Warm, 1,000 files | 77.39 [52.77–83.92] | 72.40 [64.42–78.03] | 68.85 [40.87–98.43] | 63.37 [51.92–97.44] |
| Same including 100 ms idle | 129.73 [95.62–136.09] | 80.37 [70.04–84.69] | 169.50 [141.05–199.57] | 163.70 [152.75–198.76] |

The source step fell from 11,285 [11,059–11,324] allocations and
4,828,064 [4,811,408–4,840,892] bytes per update to 10,292
[10,243–10,420] and 4,647,581 [4,646,711–4,684,706]. With 1,000 files
including idle time, allocations fell from 110,581 [105,090–147,975]
to 54,204 [54,012–54,317] and bytes from 21,850,642
[19,888,982–24,055,075] to 14,867,422 [12,755,658–15,933,056].
Parsing and the durable commit still run on every update.

To repeat, build the [driver](../../source/files/testdata/poll/main.go)
against both trees with `go build -o <binary> ./source/files/testdata/poll`
(copy the driver into the base). Run `python3 -I bench/ab.py --keep results
BASE HEAD 5`, then use another results folder and append `-period`.
The first series totals 60 idle polls or 25 updates, the second 12 updates.
Divide the saved time columns by the count. Both start with one million
rows and poll every 5 ms. The separate source step follows the first
25 updates with a memory checkpoint bucket and one idle poll per update.

## Checks

- `TestTenThousandEpochsInOneTick` runs the offset and segment merges
  with a fixed clock and a known prefix. The largest offset was 1,729
  bytes with these keys. It checks a 2 KiB ceiling at every epoch.
- `TestPartialOffsetResumesInKeyOrder` restarts after every file with
  reversed timestamps. Migration, same-tick arrivals, replaced keys,
  directory timestamp ties, watch expiry and caller mutations have
  separate coverage. The randomized seal test checks against full scans.
- `make replay-medium` matched all seven tables across 104 batches
  and 567,378 input rows. Linux and Windows are cross-checked only.
- `TestRemoteLandingListsEveryPoll` fakes NFS, SMB, CIFS, AFP, Ceph,
  FUSE and macFUSE. It counts listings on fresh and settled folders and
  checks the first poll after an arrival with the old directory time.
  Before the fix both FUSE cases missed that arrival. The local watch
  test still passes. `TestFusePartitionIsNeverSealed` also covers the
  ranged listing path.
- On December 22 one full race run failed at
  `e2e/serve_mixed_test.go:102` in `TestServeMixedGoAndSQL`. The first
  pipeline list after startup showed empty upstreams for reports and
  empty downstreams for medallion. Medallion still woke one reports
  update on each of days 1 and 2. An immediate isolated rerun and then
  the full check passed without changes. The cause is unknown.
