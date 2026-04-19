from decimal import Decimal

from apps.data_pipeline.processing.validators.transaction_validator import validate_transaction


def test_validate_transaction_ok() -> None:
    errors = validate_transaction(
        {"amount": Decimal("10.00"), "merchant": "Acme", "currency": "USD"}
    )
    assert errors == []


def test_validate_transaction_rejects_zero_amount() -> None:
    errors = validate_transaction({"amount": Decimal("0"), "merchant": "Acme"})
    assert "amount_missing_or_non_positive" in errors
