# storage-s3

The same kind of pipeline as on a local disk, with everything on S3: the
input files, the tables and the checkpoints. It works with Amazon S3 and
S3-compatible stores such as MinIO and LocalStack. The program runs the
pipeline twice: the second run reads only the new file.

## Run it with MinIO

1. Start MinIO:

   ```sh
   docker run --rm -p 9000:9000 -p 9001:9001 \
     -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin \
     minio/minio server /data --console-address :9001
   ```

2. Create a bucket named `demo` in the console at <http://localhost:9001>
   (user `minioadmin`, password `minioadmin`), or with the MinIO client:
   `mc alias set local http://localhost:9000 minioadmin minioadmin && mc mb local/demo`.

3. Run the example. The credentials come from the standard AWS variables:

   ```sh
   export AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin
   go run ./examples/storage-s3 -bucket demo -endpoint http://localhost:9000 -path-style
   ```

   From this folder, `go run . -bucket demo ...` does the same.

Each run uses a new folder in the bucket (`stream-example/run-<time>`), or
the one you give with `-prefix`. For Amazon S3, leave out `-endpoint` and
`-path-style` and give the region: `-region eu-west-1`. For LocalStack, use
`-endpoint http://localhost:4566 -path-style`.

| Flag | Default | Meaning |
|---|---|---|
| `-bucket` | `$STREAM_S3_BUCKET` | The bucket. It must exist. |
| `-prefix` | `stream-example/run-<time>` | The folder in the bucket. |
| `-endpoint` | Amazon S3, or `$AWS_ENDPOINT_URL_S3` | The S3 service URL. |
| `-region` | `$AWS_REGION`, or `us-east-1` | The region. |
| `-path-style` | off | Put the bucket in the URL path. MinIO and LocalStack need it. |
| `-v` | off | Print the engine's event log. |

## What it shows

- A location is a path or a URL. `s3://bucket/prefix?endpoint=...` works
  wherever a folder does: `ReadFiles`, `stream.Storage`,
  `engine.Checkpoints`. The settings after `?` (`endpoint`, `region`,
  `path_style`) are optional; the AWS environment variables fill in the
  rest.
- The blank import of `storage/s3` lets every package open `s3://` URLs.
- `stream.TableLocation(root, "lake")` joins a name to a URL and keeps the
  settings at the end.
- The second run uses a new engine, as after a restart. The checkpoints in
  the bucket say which files were read, so it reads only `2.jsonl`.

`go test ./examples/storage-s3` runs the example against a fake S3 server
in the test process, so it needs no bucket.
