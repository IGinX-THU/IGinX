"""Generate native interoperability fixtures without requiring the writers on CI readers."""
import argparse
from pathlib import Path
import shutil
import tempfile

ROOT = Path(__file__).resolve().parent


def excel(convert_gbk=False):
    """Requires Excel for Windows with a GBK system locale for xlCSV."""
    import win32com.client

    app = win32com.client.DispatchEx("Excel.Application")
    try:
        app.Visible = False
        app.DisplayAlerts = False
        with tempfile.TemporaryDirectory() as tmp:
            for name, file_format, encoding in (("gbk", 6, "gbk"), ("bom", 62, "utf-8-sig")):
                if name == "bom" and convert_gbk:
                    # Excel 2016 perpetual editions without xlCSVUTF8 still export xlCSV.
                    data = (ROOT / "gbk.csv").read_bytes().decode("gbk")
                    (ROOT / "bom.csv").write_bytes(data.encode("utf-8-sig"))
                    continue
                book = app.Workbooks.Add()
                path = Path(tmp) / (name + ".csv")
                try:
                    book.Worksheets(1).Range("A1:B2").Value = (("编号", "名称"), (1, "测试"))
                    book.SaveAs(str(path), FileFormat=file_format, Local=True)
                finally:
                    book.Close(False)
                data = path.read_bytes()
                if data.decode(encoding).splitlines() != ["编号,名称", "1,测试"]:
                    raise ValueError("Check the Excel CSV encoding and regional delimiter")
                if name == "bom" and not data.startswith(b"\xef\xbb\xbf"):
                    raise ValueError("Excel did not emit a BOM")
                (ROOT / path.name).write_bytes(data)
    finally:
        app.Quit()


def spark():
    """Creates a single Spark-written, Snappy compressed Parquet file with INT96."""
    from pyspark.sql import SparkSession

    with tempfile.TemporaryDirectory() as tmp:
        session = (SparkSession.builder.master("local[1]").appName("FileLsm fixtures")
                   .config("spark.sql.session.timeZone", "UTC")
                   .config("spark.sql.parquet.outputTimestampType", "INT96")
                   .config("spark.ui.enabled", "false").getOrCreate())
        try:
            frame = session.sql("""
                SELECT 10L AS id, TIMESTAMP '1970-01-01 00:00:01.000001' AS stamp,
                       CAST(12.30 AS DECIMAL(9,2)) AS price, array(1,2) AS nested
            """)
            dest = Path(tmp) / "spark"
            frame.coalesce(1).write.option("compression", "snappy").parquet(dest.as_uri())
            part, = dest.glob("part-*.parquet")
            shutil.copyfile(part, ROOT / "spark.parquet")
        finally:
            session.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("writer", choices=("excel", "spark"))
    parser.add_argument("--convert-gbk", action="store_true",
                        help="Transcode Excel's GBK export on versions without xlCSVUTF8")
    args = parser.parse_args()
    if args.writer == "excel":
        excel(args.convert_gbk)
    else:
        spark()
