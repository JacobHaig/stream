# run-serve

A SQL project run as a service, with the dashboard, an HTTP API and
Prometheus metrics, as `stream serve` does. While the service runs, the
program drops an input file and asks the API for the updates it causes.

```sh
go run ./examples/run-serve              # from the repo root; stops after 5s
go run .                                 # from this folder
go run ./examples/run-serve -wait        # stays up until Ctrl-C: open the dashboard
go run ./examples/run-serve -keep        # keep the temporary folder and say where it is
go run ./examples/run-serve -addr 127.0.0.1:8090   # if 8081 is taken
go run ./examples/run-serve -v           # also print the service's log
```

The dashboard is at <http://127.0.0.1:8081/>. The address is reachable
from this machine only, so it needs no token.

## Files

- [`project/stream.yaml`](project/stream.yaml): the service: two
  pipelines, each a folder of `.sql` files, with their triggers.
- [`project/pipelines/ingest/orders.sql`](project/pipelines/ingest/orders.sql):
  pipeline `ingest`, a streaming table over `landing/orders/`.
- [`project/pipelines/reports/spend.sql`](project/pipelines/reports/spend.sql):
  pipeline `reports`, which reads the table `orders` of `ingest` by name.
- [`main.go`](main.go): copies `project/` into a new folder, serves it,
  drops a file, and prints what the API reports.

## What it shows

- `config.Load` reads `stream.yaml`, and `server.FromConfig` builds the
  service from it. Options given after the config override it: here the
  address (`-addr`) and the log level.
- Each pipeline checks its sources on its trigger (`every: 500ms`). A
  pipeline that reads another's table also runs after each of its updates:
  the `reports` update has the cause `upstream`.
- The API: `/api/pipelines/{p}/updates` lists the updates of a pipeline,
  and `/api/tables/{p}/{t}/preview` returns rows of a table. See
  [server/API.md](../../server/API.md) for every endpoint.
- Canceling the context passed to `Run` stops the service cleanly; so does
  Ctrl-C.

The same project runs with the command line tool:

```sh
go run ./cmd/stream serve <project folder>
```
