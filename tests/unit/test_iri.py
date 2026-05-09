import pytest

from pipelines.common.iri import (
    LEI_NS,
    cik_uri,
    facility_uri,
    filing_uri,
    is_valid_lei,
    lei_uri,
    normalize_cik,
    party_uri,
    unresolved_entity_uri,
)


def test_lei_validation_accepts_iso17442():
    assert is_valid_lei("549300V1Q3OF7HOQTI13")
    assert is_valid_lei("ABCDEFGHIJ1234567890")


@pytest.mark.parametrize("bad", ["", "abc", "549300V1Q3OF7HOQTI1A", "549300V1Q3OF7HOQTI133"])
def test_lei_validation_rejects_bad_inputs(bad):
    assert not is_valid_lei(bad)


def test_lei_uri_round_trip():
    lei = "549300V1Q3OF7HOQTI13"
    assert lei_uri(lei) == f"{LEI_NS}{lei}"


def test_lei_uri_raises_on_invalid():
    with pytest.raises(ValueError):
        lei_uri("not-a-lei")


def test_normalize_cik_zero_pads():
    assert normalize_cik("123") == "0000000123"
    assert normalize_cik(123) == "0000000123"
    assert normalize_cik("0000000123") == "0000000123"


@pytest.mark.parametrize("bad", [None, "", "abc", "12345678901"])
def test_normalize_cik_rejects(bad):
    assert normalize_cik(bad) is None


def test_filing_uri_requires_well_formed_accession():
    assert filing_uri("0001045810-25-000007").endswith("0001045810-25-000007")
    with pytest.raises(ValueError):
        filing_uri("not-an-accession")


def test_facility_uri_includes_os_id():
    assert facility_uri("OSH_ABC123") == \
        "https://akshaydeshneni.github.io/altdata-kg/ontology#facility/OSH_ABC123"


def test_party_uri_uses_cik_when_numeric():
    uri = party_uri("123")
    assert uri.endswith("/cik/0000000123")


def test_party_uri_falls_back_to_hash_for_names():
    uri = party_uri("Jane Doe")
    assert "/sha1/" in uri


def test_unresolved_uri_is_deterministic():
    assert unresolved_entity_uri("ACME") == unresolved_entity_uri("acme")
