from apps.data_pipeline.processing.parsers.regex_parser import parse_transaction_from_body


def test_parse_transaction_from_body_extracts_fields() -> None:
    body = "Your order of $42.50 at Example Co on 2026-01-15 was confirmed."
    row = parse_transaction_from_body(body)
    assert str(row["amount"]) == "42.50"
    assert row["merchant"] == "Example Co"
    assert row["txn_date"].isoformat() == "2026-01-15"
