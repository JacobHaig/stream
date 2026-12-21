"""Compare nested copies with the stream snapshots in expected.json.

Run by scripts/test-delta-readers.sh beside its flat reader tests.
"""

import base64
import collections
import datetime
import decimal
import json
import pathlib
import runpy
import sys
import warnings

import pyarrow


def stream_json(value):
    """Match row.Value.AppendJSON for the scalar leaves JSON cannot hold."""
    if isinstance(value, decimal.Decimal):
        return format(value, "f")
    if isinstance(value, bytes):
        return base64.b64encode(value).decode()
    if isinstance(value, datetime.datetime):
        return value.astimezone(datetime.timezone.utc).isoformat().replace("+00:00", "Z")
    if isinstance(value, datetime.date):
        return value.isoformat()
    raise TypeError(type(value))


def rows(lines):
    result = collections.Counter()
    for line in lines:
        weight = line.pop("_weight", 1)
        result[json.dumps(line, sort_keys=True, default=stream_json)] += weight
    return result


def read_rows(table):
    # Check logical types too. A map otherwise looks like a struct in JSON.
    if "items" in table.column_names:
        item = table.schema.field("items").type.value_type
        prices = item.field("prices").type
        assert pyarrow.types.is_map(prices), prices
        assert prices.item_type.value_type == pyarrow.decimal128(38, 4), prices
        assert pyarrow.types.is_timestamp(item.field("stamp").type), item
        assert pyarrow.types.is_date(item.field("day").type), item
    else:
        assert pyarrow.types.is_map(table.schema.field("attrs").type), table.schema
        assert pyarrow.types.is_struct(table.schema.field("item").type), table.schema
    return rows(table.to_pylist(maps_as_pydicts="strict"))


def main(root):
    readers = runpy.run_path(str(pathlib.Path(__file__).with_name("delta-readers.py")))["READERS"]
    warnings.simplefilter("ignore", DeprecationWarning)
    cases = sorted(root.iterdir())
    if not cases:
        raise ValueError("no nested images")
    for case in cases:
        expected = json.loads((case / "expected.json").read_text())
        accepted = [rows(lines) for lines in expected["accept"]]
        for name, read in readers:
            actual = read_rows(read(str(case / "copy")))
            if actual not in accepted:
                raise ValueError(f"{case.name} {name}: got {actual}, expected one of {accepted}")
            print(f"ok   {case.name:34} {name:30} {sum(actual.values())} rows")


if __name__ == "__main__":
    main(pathlib.Path(sys.argv[1]))
