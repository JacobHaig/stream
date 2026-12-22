"""Write a nested delta-rs table and check read_delta after each commit."""

import json
import pathlib
import runpy
import sys

import deltalake
import pyarrow as pa

folder = pathlib.Path(__file__).parent
path = str(folder / "foreign")
action = sys.argv[1]

if action == "create":
    item = pa.struct([("label", pa.string()), ("attrs", pa.map_(pa.string(), pa.list_(pa.int64())))])
    schema = pa.schema([("id", pa.int64()), ("items", pa.list_(item))])
    full = {"label": "first", "attrs": {"z": [1, None, 3], "a": None, "b": []}}
    lines = [
        None,
        [],
        [None],
        [{"label": None, "attrs": None}, {"label": None, "attrs": {}}],
        [full, None, full],
        [full],
    ]
    data = pa.table({"id": list(range(len(lines))), "items": lines}, schema=schema)
    deltalake.write_deltalake(path, data)
    deltalake.DeltaTable(path).create_checkpoint()
elif action == "update":
    result = deltalake.DeltaTable(path).update(predicate="id = 5", updates={"items": "NULL"})
    assert result["num_updated_rows"] == 1, result
elif action == "delete":
    result = deltalake.DeltaTable(path).delete("id = 4")
    assert result["num_deleted_rows"] == 1, result
elif action == "compare":
    readers = runpy.run_path(str(folder / "delta-readers.py"))["READERS"]
    shown = json.loads((folder / "foreign.json").read_text())
    actual = sorted(shown["rows"], key=lambda line: line["id"])
    for name, read in readers:
        rows = read(path).to_pylist(maps_as_pydicts="strict")
        expected = sorted(rows, key=lambda line: line["id"])
        if actual != expected:
            raise ValueError(f"{name}: read_delta got {actual}, expected {expected}")
        print(f"ok   nested delta-rs v{deltalake.DeltaTable(path).version()}  read_delta and {name}  {len(rows)} rows")
else:
    raise ValueError(action)
