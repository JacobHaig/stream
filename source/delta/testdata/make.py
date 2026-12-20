"""Write the files read by TestReadsAnotherWritersFile and
TestReadsAnotherWritersDecimals.

Needs pyarrow (21.0.0 wrote the committed files). The tests only read
them, so nothing in this repo depends on Python.
"""

import datetime
import decimal
import pathlib

import pyarrow as pa
import pyarrow.parquet as pq

MICROS = pa.timestamp("us", tz="UTC")
count = 1500


def column(make, kind, first=None):
    """One value a row; every third row, from the second, is NULL."""
    values = [None if number % 3 == 1 else make(number) for number in range(count)]
    if first is not None:
        values[0] = first
    return pa.array(values, kind)


def moment(number):
    return number * 1_000_001


epoch = datetime.date(1970, 1, 1)
columns = {
    "flag": column(lambda number: number % 2 == 0, pa.bool_()),
    "tiny": column(lambda number: number % 100, pa.int8(), -(2**7)),
    "small": column(lambda number: number, pa.int16(), -(2**15)),
    "whole": column(lambda number: number, pa.int32(), -(2**31)),
    "big": column(lambda number: number, pa.int64(), -(2**63)),
    "single": column(lambda number: number + 0.5, pa.float32()),
    "precise": column(lambda number: 0.1 + number / 10, pa.float64()),
    "label": column(lambda number: f"é{number}", pa.string()),
    "raw": column(lambda number: bytes([number % 256, 255]), pa.binary()),
    "day": column(lambda number: epoch + datetime.timedelta(days=number), pa.date32(), epoch - datetime.timedelta(days=1)),
    "at": column(moment, MICROS, -1),
    "extra": column(lambda number: number, pa.int64()),
}
folder = pathlib.Path(__file__).parent
table = pa.table(columns)

nanos = table["at"].cast(pa.timestamp("ns", tz="UTC"))
pq.write_table(
    table.append_column("at_nanos", nanos),
    folder / "pyarrow.parquet",
    compression="zstd",
    row_group_size=1100,
    data_page_size=4096,
)
# INT96 is a setting of a whole file. It is what Spark writes by default.
pq.write_table(
    table.select(["big", "at"]),
    folder / "pyarrow-int96.parquet",
    compression="snappy",
    use_deprecated_int96_timestamps=True,
)

# Python rounds a decimal to 28 digits unless told otherwise.
decimal.getcontext().prec = 50

# Decimals, in both layouts: Spark and Delta store the unscaled number as
# INT32 up to precision 9 and INT64 up to 18 (store_decimal_as_integer);
# Arrow stores it as FIXED_LEN_BYTE_ARRAY by default. A third of the rows,
# from the second, are NULL; the first holds the extremes of each type.
def money(number):
    return decimal.Decimal(number * 7 - 5000).scaleb(-2)


def ledger(number):
    return decimal.Decimal(number * 104729 - 70000000).scaleb(-4)


def huge(number):
    sign = -1 if number % 2 else 1
    return decimal.Decimal(sign * (10**37 + number * 1234567890123456789)).scaleb(-10)


decimals = pa.table(
    {
        "price": column(money, pa.decimal128(9, 2), decimal.Decimal("-9999999.99")),
        "ledger": column(ledger, pa.decimal128(18, 4), decimal.Decimal("99999999999999.9999")),
        "huge": column(huge, pa.decimal128(38, 10), decimal.Decimal("-" + "9" * 28 + "." + "9" * 10)),
    }
)
pq.write_table(decimals, folder / "pyarrow-decimal-integers.parquet", compression="snappy", store_decimal_as_integer=True)
pq.write_table(decimals, folder / "pyarrow-decimal-fixed.parquet", compression="zstd", row_group_size=1100)
