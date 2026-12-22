"""Compare the service test copy in MinIO with its stream table."""

import json
import os
import runpy
from pathlib import Path
from urllib.parse import urlsplit

import deltalake
import duckdb


helper = runpy.run_path(str(Path(__file__).with_name("nested_copy_test.py")))
folder = Path(os.environ["STREAM_DELTA_MINIO_CASE"])
location = (folder / "url").read_text()
expected = helper["rows"](json.loads((folder / "expected.json").read_text())["accept"][0])
endpoint = os.environ["STREAM_S3_TEST_ENDPOINT"]


def compare(name, table):
    actual = helper["read_rows"](table)
    if actual != expected:
        raise ValueError(f"{name} got {actual}, expected {expected}")
    print(f"ok   {name} read {sum(actual.values())} rows over S3")


source = deltalake.DeltaTable(location, storage_options={
    "AWS_ENDPOINT_URL": endpoint, "AWS_ALLOW_HTTP": "true",
    "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
})
for engine in ["datafusion", "pyarrow"]:
    compare(f"delta-rs {engine}", source.to_pyarrow_table(engine=engine))

with duckdb.connect() as connection:
    connection.execute("INSTALL delta; LOAD delta; INSTALL httpfs; LOAD httpfs")
    connection.execute(f"""
        CREATE SECRET (TYPE s3, PROVIDER credential_chain, CHAIN 'env',
                       ENDPOINT '{urlsplit(endpoint).netloc}', URL_STYLE 'path', USE_SSL false)
    """)
    compare("DuckDB", connection.sql("SELECT * FROM delta_scan(?)", params=[location]).to_arrow_table())
