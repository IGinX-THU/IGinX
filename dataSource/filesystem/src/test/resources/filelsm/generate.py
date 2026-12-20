"""Recreate the small external files using pyarrow, duckdb and polars."""
from decimal import Decimal
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.feather as feather
import pyarrow.parquet as pq


def arrow_files(root):
    table = pa.table({
        "key": pa.array([10, 20, 30], type=pa.int64()),
        "label": pa.array(["中文", "中文", "x"]).dictionary_encode(),
        "bytes": pa.array([None, b"", b"\x00\xff"], type=pa.binary()),
        "fixed": pa.array([b"\x00\xff", b"ab", b"cd"], type=pa.binary(2)),
        "low": pa.array([Decimal("12.30"), None, Decimal("-1.23")], type=pa.decimal128(9, 2)),
        "high": pa.array([Decimal("1234567890123456.78"), None, None], type=pa.decimal128(20, 2)),
        "stamp": pa.array([1000000001, None, None], type=pa.timestamp("ns")),
        "day": pa.array([2, None, None], type=pa.date32()),
        "list": [[1], None, []],
    })
    for codec in ("none", "snappy", "gzip", "zstd", "lz4", "brotli"):
        pq.write_table(table, root / f"{codec}.parquet", compression=codec,
                       store_decimal_as_integer=True, use_deprecated_int96_timestamps=True)
    feather.write_feather(table, root / "lz4.feather", compression="lz4", chunksize=2)
    with (root / "stream.ipc").open("wb") as output:
        options = pa.ipc.IpcWriteOptions(compression="zstd")
        with pa.ipc.new_stream(output, table.schema, options=options) as stream:
            stream.write_table(table, max_chunksize=2)
    duckdb.sql("SELECT 10::BIGINT AS id, TIMESTAMP '1970-01-01 00:00:01' AS stamp").write_parquet(
        str(root / "duckdb.parquet"), compression="snappy"
    )
    for name, encoding in (("gbk", "gbk"), ("bom", "utf-8-sig")):
        (root / f"{name}.csv").write_bytes("编号,名称\r\n1,测试\r\n".encode(encoding))


def polars_files(root):
    import polars as pl
    frame = pl.DataFrame({"id": [10], "stamp": [1000000]})
    frame.write_parquet(root / "polars.parquet", compression="zstd")
    frame.write_ipc(root / "polars.feather", compression="lz4")


if __name__ == "__main__":
    directory = Path(__file__).resolve().parent
    arrow_files(directory)
    polars_files(directory)
