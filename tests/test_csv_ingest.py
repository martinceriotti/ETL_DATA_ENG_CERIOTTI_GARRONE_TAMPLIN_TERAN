import os

import pytest

pytestmark = pytest.mark.spark

COLUMNS = ("IATA_CODE", "AIRPORT", "LATITUDE")


@pytest.fixture
def raw_df(spark, spark_tmp_dir):
    from vuelos.bronze.csv_ingest import read_raw_csv

    path = os.path.join(spark_tmp_dir, "airports.csv")
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(
            "IATA_CODE,AIRPORT,LATITUDE\n"
            'ABE,"Lehigh Valley, Allentown",40.65\n'  # coma dentro de comillas: válida
            "ECP,Northwest Florida Beaches,\n"  # campo vacío al final: válida
            "BAD,solo dos campos\n"  # faltan campos
            "XXX,sobran,campos,acá\n"  # sobran campos
        )
    return read_raw_csv(spark, path, COLUMNS, batch_id="test-batch")


def test_all_data_columns_are_strings(raw_df):
    types = dict(raw_df.dtypes)
    assert all(types[c] == "string" for c in COLUMNS)


def test_split_valid_and_rejected(raw_df):
    from vuelos.bronze.csv_ingest import split_valid_rejected

    valid, rejected = split_valid_rejected(raw_df, COLUMNS, "airports")
    valid_rows = {r["IATA_CODE"]: r for r in valid.collect()}
    rejected_rows = rejected.collect()

    assert set(valid_rows) == {"ABE", "ECP"}
    assert valid_rows["ABE"]["AIRPORT"] == "Lehigh Valley, Allentown"
    assert valid_rows["ECP"]["LATITUDE"] is None

    assert {r["raw_record"].split(",")[0] for r in rejected_rows} == {"BAD", "XXX"}
    assert all(r["source_table"] == "airports" and r["reject_reason"] for r in rejected_rows)


def test_lineage_columns(raw_df):
    from vuelos.bronze.csv_ingest import split_valid_rejected
    from vuelos.common.lineage import LINEAGE_COLUMNS

    valid, _ = split_valid_rejected(raw_df, COLUMNS, "airports")
    row = valid.first()
    assert row["_batch_id"] == "test-batch"
    assert row["_source_file"].endswith("airports.csv")
    assert all(row[c] is not None for c in LINEAGE_COLUMNS)
    assert "_corrupt_record" not in valid.columns
