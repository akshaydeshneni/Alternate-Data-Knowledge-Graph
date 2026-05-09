"""Sanity checks on the curated semi seed file."""

from __future__ import annotations

import csv
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SEED = ROOT / "pipelines" / "universe" / "seed_semiconductors.csv"

VALID_SEGMENTS = {"Designer", "Foundry", "IDM", "Equipment", "Materials", "OSAT", "EDA"}


def test_seed_has_expected_columns():
    with SEED.open() as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames == [
            "legalName", "ticker", "cik", "country", "segment", "subsegment"
        ]


def test_seed_segments_are_in_allowed_set():
    with SEED.open() as fh:
        for row in csv.DictReader(fh):
            assert row["segment"] in VALID_SEGMENTS, row


def test_seed_has_at_least_60_companies():
    with SEED.open() as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) >= 60, f"only {len(rows)} seed rows"
