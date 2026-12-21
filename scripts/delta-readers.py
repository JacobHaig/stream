"""Read Delta copies of stream tables with delta-rs and DuckDB, and compare
their rows with what stream says the tables hold.

scripts/test-delta-readers.sh runs this in a throwaway environment; see
that script. Two modes:

    delta-readers.py project LAKE EXPECTED TABLE...
        LAKE/<table>_delta is the copy of each table, and
        EXPECTED/<table>.json is `stream show <table> --json --limit 0`.

    delta-readers.py cases ROOT
        Each folder under ROOT holds a copy (copy/) and expected.json:
        {"schema": [...], "accept": [[row, ...], ...]}. The copy must read
        as one of the accepted row lists. The Go crash test writes these.

    delta-readers.py stream EXPECTED READ TABLE...
        READ/<table>.json is `stream show` of a view that reads the copy
        of the table with stream's own Delta reader (read_delta); it must
        hold the rows of EXPECTED/<table>.json. No outside reader runs.

A row of the copy and a row of stream are compared by value, column by
column, with the column type stream gives: an exact decimal must arrive
as a decimal, never as a float. A copy written with
delta.copy.weights = 'column' has a _weight column; each of its rows
counts that many times.

Exit code 0 when every reader read every copy as expected, 1 otherwise.
"""

import base64
import collections
import datetime
import decimal
import json
import os
import sys
import warnings

import deltalake
import duckdb
import pyarrow

EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)


def micros(moment):
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=datetime.timezone.utc)
    return (moment - EPOCH) // datetime.timedelta(microseconds=1)


def from_stream(kind, value):
    """A value of `stream show --json`, in the form compared."""
    if value is None:
        return None
    if kind.startswith("decimal"):
        return ("decimal", decimal.Decimal(value))
    if kind == "timestamp":
        return ("timestamp", micros(datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))))
    if kind == "date":
        return ("date", value)
    if kind == "bytes":
        return ("bytes", base64.b64decode(value))
    if kind == "float":
        return ("float", float(value))
    if kind == "int":
        return ("int", int(value))
    if kind == "bool":
        return ("bool", bool(value))
    return ("string", value)


def from_reader(kind, value):
    """A value a Delta reader returned, in the form compared. The type of
    the value must be the one the stream type maps to."""
    if value is None:
        return None
    if kind.startswith("decimal"):
        if not isinstance(value, decimal.Decimal):
            raise TypeError("a %s column read as %s, not as a decimal" % (kind, type(value).__name__))
        return ("decimal", value)
    if kind == "timestamp":
        if not isinstance(value, datetime.datetime):
            raise TypeError("a timestamp column read as %s" % type(value).__name__)
        return ("timestamp", micros(value))
    if kind == "date":
        if not isinstance(value, datetime.date) or isinstance(value, datetime.datetime):
            raise TypeError("a date column read as %s" % type(value).__name__)
        return ("date", value.isoformat())
    if kind == "bytes":
        if not isinstance(value, (bytes, bytearray)):
            raise TypeError("a binary column read as %s" % type(value).__name__)
        return ("bytes", bytes(value))
    if kind == "float":
        return ("float", float(value))
    if kind == "int":
        if isinstance(value, bool) or not isinstance(value, int):
            raise TypeError("a bigint column read as %s" % type(value).__name__)
        return ("int", value)
    if kind == "bool":
        if not isinstance(value, bool):
            raise TypeError("a boolean column read as %s" % type(value).__name__)
        return ("bool", value)
    return ("string", value)


def stream_rows(schema, rows):
    out = collections.Counter()
    for line in rows:
        out[tuple(from_stream(column["type"], line.get(column["name"])) for column in schema)] += 1
    return out


def reader_rows(schema, table):
    """The rows of an Arrow table, expanded by _weight when the copy has
    one and the table does not."""
    names = [column["name"] for column in schema]
    weighted = "_weight" in table.column_names and "_weight" not in names
    missing = [name for name in names if name not in table.column_names]
    if missing:
        raise TypeError("the copy has no column %s (it has %s)" % (missing, table.column_names))
    out = collections.Counter()
    for line in table.to_pylist():
        key = tuple(from_reader(column["type"], line[column["name"]]) for column in schema)
        out[key] += line["_weight"] if weighted else 1
    return out


def read_delta_rs(engine):
    """delta-rs reads a table through one of two engines: its own Rust
    reader (datafusion) or pyarrow. Both are checked."""

    def read(path):
        return deltalake.DeltaTable(path).to_pyarrow_table(engine=engine)

    return read


def read_duckdb(path):
    connection = duckdb.connect()
    connection.execute("SET TimeZone = 'UTC'")
    connection.execute("LOAD delta")
    quoted = "'" + path.replace("'", "''") + "'"
    return connection.sql("SELECT * FROM delta_scan(%s)" % quoted).to_arrow_table()


READERS = [
    ("delta-rs %s (datafusion)" % deltalake.__version__, read_delta_rs("datafusion")),
    ("delta-rs %s (pyarrow)" % deltalake.__version__, read_delta_rs("pyarrow")),
    ("DuckDB %s delta_scan" % duckdb.__version__, read_duckdb),
]


def check(name, path, schema, accepted):
    """Read the copy at path with every reader. It must be one of the
    accepted row multisets. Returns the number of failures."""
    failures = 0
    for reader, read in READERS:
        try:
            got = reader_rows(schema, read(path))
        except Exception as problem:  # a reader that cannot read the copy is a failure
            print("FAIL %-34s %-30s %s: %s" % (name, reader, type(problem).__name__, problem))
            failures += 1
            continue
        if any(got == want for want in accepted):
            print("ok   %-34s %-30s %d rows" % (name, reader, sum(got.values())))
            continue
        failures += 1
        print("FAIL %-34s %-30s the rows differ" % (name, reader))
        nearest = accepted[-1]
        for key in sorted(set(got) | set(nearest), key=repr):
            if got[key] != nearest[key]:
                print("       %s: copy %d, stream %d" % (key, got[key], nearest[key]))
    return failures


def project(lake, expected, tables):
    failures = 0
    for table in tables:
        with open(os.path.join(expected, table + ".json")) as source:
            shown = json.load(source)
        failures += check(table, os.path.join(lake, table + "_delta"), shown["schema"], [stream_rows(shown["schema"], shown["rows"])])
    return failures


def cases(root):
    failures, count = 0, 0
    for case in sorted(os.listdir(root)):
        folder = os.path.join(root, case)
        with open(os.path.join(folder, "expected.json")) as source:
            expected = json.load(source)
        accepted = [stream_rows(expected["schema"], rows) for rows in expected["accept"]]
        failures += check(case, os.path.join(folder, "copy"), expected["schema"], accepted)
        count += 1
    if count == 0:
        print("FAIL no crash images under %s" % root)
        return 1
    return failures


def stream_read(expected, read, tables):
    """Compare the rows stream's own Delta reader read from each copy
    with the rows of the table."""
    failures = 0
    for table in tables:
        with open(os.path.join(expected, table + ".json")) as source:
            shown = json.load(source)
        with open(os.path.join(read, table + ".json")) as source:
            got_shown = json.load(source)
        names = [column["name"] for column in got_shown["schema"]]
        weighted = "_weight" in names and "_weight" not in [column["name"] for column in shown["schema"]]
        got = collections.Counter()
        for line in got_shown["rows"]:
            key = tuple(from_stream(column["type"], line.get(column["name"])) for column in shown["schema"])
            got[key] += int(line["_weight"]) if weighted else 1
        want = stream_rows(shown["schema"], shown["rows"])
        if got == want:
            print("ok   %-34s %-30s %d rows" % (table, "stream read_delta", sum(got.values())))
            continue
        failures += 1
        print("FAIL %-34s %-30s the rows differ" % (table, "stream read_delta"))
        for key in sorted(set(got) | set(want), key=repr):
            if got[key] != want[key]:
                print("       %s: read_delta %d, stream %d" % (key, got[key], want[key]))
    return failures


def main(arguments):
    if arguments[:1] == ["stream"] and len(arguments) >= 4:
        return 1 if stream_read(arguments[1], arguments[2], arguments[3:]) else 0
    # The pyarrow engine of delta-rs warns that it will go; it is still
    # checked while it is there.
    warnings.simplefilter("ignore", DeprecationWarning)
    duckdb.connect().execute("INSTALL delta")
    print("readers: %s; pyarrow %s" % (", ".join(name for name, _ in READERS), pyarrow.__version__))
    if arguments[:1] == ["project"] and len(arguments) >= 4:
        failures = project(arguments[1], arguments[2], arguments[3:])
    elif arguments[:1] == ["cases"] and len(arguments) == 2:
        failures = cases(arguments[1])
    else:
        print(__doc__)
        return 2
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
