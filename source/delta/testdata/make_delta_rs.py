"""Write the Delta table read by TestReadsADeltaRSCheckpoint:
testdata/delta-rs-checkpoint, a table that delta-rs wrote, checkpointed
and cleaned up, so that its log starts at a checkpoint and version 0 is
gone, and testdata/delta-rs-checkpoint.json, the rows that delta-rs and
DuckDB read from it (they must agree).

Needs deltalake, duckdb and pyarrow; deltalake 1.7.0 and duckdb 2.0.1
wrote the committed files, in the venv of scripts/test-delta-readers.sh:

    python -I make_delta_rs.py <the testdata folder>

The tests only read the result, so nothing in this repo depends on
Python.
"""

import json
import pathlib
import shutil
import sys

import deltalake
import duckdb
import pyarrow as pa

folder = pathlib.Path(sys.argv[1])
path = folder / "delta-rs-checkpoint"
shutil.rmtree(path, ignore_errors=True)

schema = pa.schema([("id", pa.int64()), ("name", pa.string()), ("amount", pa.float64()), ("region", pa.string())])


def rows(first, count):
    regions = ["north", "south", None]
    return pa.table(
        {
            "id": list(range(first, first + count)),
            "name": [None if number % 4 == 0 else "name-%d" % number for number in range(first, first + count)],
            "amount": [number / 4 for number in range(first, first + count)],
            "region": [regions[number % 3] for number in range(first, first + count)],
        },
        schema=schema,
    )


# Log entries go at the next clean-up; deleted files stay (no VACUUM).
config = {"delta.logRetentionDuration": "interval 0 days", "delta.checkpointInterval": "1000"}
deltalake.write_deltalake(str(path), rows(1, 6), partition_by=["region"], configuration=config)  # 0
deltalake.write_deltalake(str(path), rows(7, 6), mode="append")  # 1
table = deltalake.DeltaTable(str(path))
table.delete("id % 5 = 0")  # 2: rewrites the files that held 5 and 10
table = deltalake.DeltaTable(str(path))
table.update(predicate="id = 3", updates={"name": "'renamed'"})  # 3
table = deltalake.DeltaTable(str(path))
table.create_checkpoint()  # of version 3
deltalake.write_deltalake(str(path), rows(13, 3), mode="append")  # 4
table = deltalake.DeltaTable(str(path))
table.delete("id = 1")  # 5
table = deltalake.DeltaTable(str(path))
removed = table.cleanup_metadata()
log = sorted(entry.name for entry in (path / "_delta_log").iterdir())
print("log:", log)
if "00000000000000000000.json" in log or "00000000000000000003.checkpoint.parquet" not in log:
    sys.exit("the clean-up did not cut the log at the checkpoint")


def key(line):
    return json.dumps(line, sort_keys=True)


def normal(table):
    return sorted((dict(line) for line in table.select(schema.names).to_pylist()), key=key)


read_by_delta_rs = normal(deltalake.DeltaTable(str(path)).to_pyarrow_table())
connection = duckdb.connect()
connection.execute("LOAD delta")
read_by_duckdb = normal(connection.sql("SELECT * FROM delta_scan('%s')" % str(path).replace("'", "''")).to_arrow_table())
if read_by_delta_rs != read_by_duckdb:
    sys.exit("delta-rs and DuckDB read different rows:\n%s\n%s" % (read_by_delta_rs, read_by_duckdb))
with open(folder / "delta-rs-checkpoint.json", "w") as out:
    json.dump(
        {"writer": "deltalake %s" % deltalake.__version__, "readers": "deltalake %s, duckdb %s" % (deltalake.__version__, duckdb.__version__), "rows": read_by_delta_rs},
        out,
        indent=1,
    )
print("%d rows, as delta-rs and DuckDB read them" % len(read_by_delta_rs))
