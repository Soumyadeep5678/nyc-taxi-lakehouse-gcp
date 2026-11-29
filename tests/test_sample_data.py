from make_sample_data import DEFECTS, DUPLICATE_SHARE, SCHEMA, generate


def test_sample_month_has_tlc_schema_and_defects():
    table = generate(2024, 1, rows=2000)
    assert table.schema == SCHEMA
    assert table.num_rows == 2000 + int(2000 * DUPLICATE_SHARE)

    trips = table.to_pylist()
    assert sum(t["trip_distance"] == 0 for t in trips) > 0
    assert sum(t["total_amount"] < 0 for t in trips) > 0
    assert sum(t["PULocationID"] == 999 for t in trips) > 0
    assert sum(DEFECTS.values()) < 0.10  # stays under the default quality gate


def test_generation_is_deterministic():
    assert generate(2024, 2, rows=200).equals(generate(2024, 2, rows=200))
