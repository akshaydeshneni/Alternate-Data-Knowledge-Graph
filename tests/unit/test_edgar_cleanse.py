from __future__ import annotations

from pathlib import Path

from pyspark.sql import Row

from pipelines.edgar.ingest_filings import cleanse, read_master_idx

ROOT = Path(__file__).resolve().parents[2]
SAMPLE_IDX = ROOT / "data" / "samples" / "edgar" / "master" / "*.idx"


def test_cleanse_zero_pads_cik_and_extracts_accession(spark):
    raw = spark.createDataFrame([
        Row(cik="1045810", company="NVIDIA CORP", formType="10-K", filedDate="2025-02-21",
            filename="edgar/data/1045810/0001045810-25-000007-index.htm"),
        Row(cik="2488",    company="ADVANCED MICRO DEVICES", formType="10-Q", filedDate="2025-08-01",
            filename="edgar/data/2488/0000002488-25-000010-index.htm"),
    ])
    out = cleanse(raw).collect()
    by_cik = {r["cik"]: r for r in out}
    assert "0001045810" in by_cik
    assert by_cik["0001045810"]["accession"] == "0001045810-25-000007"
    assert by_cik["0001045810"]["primaryDocUrl"].startswith("https://www.sec.gov/Archives/")
    assert "0000002488" in by_cik


def test_cleanse_drops_rows_without_valid_accession(spark):
    raw = spark.createDataFrame([
        Row(cik="1045810", company="ACME", formType="10-K", filedDate="2025-02-21",
            filename="edgar/data/1045810/missing-accession.htm"),
    ])
    out = cleanse(raw).collect()
    assert out == []


def test_read_master_idx_skips_header_and_keeps_form_rows(spark):
    df = read_master_idx(spark, str(SAMPLE_IDX))
    rows = df.collect()
    # Sample idx has 12 form rows, all of supported types, none header lines.
    assert len(rows) == 12
    forms = {r["formType"] for r in rows}
    assert forms.issubset({"10-K", "10-Q", "8-K"})
    # Header description line ("Description:           Master Index ...") must be excluded.
    assert all(r["cik"].isdigit() for r in rows)
