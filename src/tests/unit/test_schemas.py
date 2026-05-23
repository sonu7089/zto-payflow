import pytest
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, DateType,
    DecimalType, IntegerType, BooleanType, ArrayType, MapType
)
from src.lib.schemas import (
    TRANSACTION_SCHEMA,
    MERCHANT_SCHEMA,
    USER_SCHEMA,
    DEVICE_SCHEMA,
    FRAUD_LABEL_SCHEMA,
    EXCHANGE_RATE_SCHEMA
)

def test_transaction_schema_has_correct_fields():
    fields = {f.name: f.dataType for f in TRANSACTION_SCHEMA.fields}
    expected_fields = [
        "txn_id", "user_id", "merchant_id", "txn_type", "amount",
        "currency", "txn_timestamp", "source_country", "dest_country",
        "channel", "device_id", "payment_method", "metadata", "status",
        "failure_reason", "created_at"
    ]
    for field in expected_fields:
        assert field in fields

def test_transaction_amount_is_decimal():
    fields = {f.name: f.dataType for f in TRANSACTION_SCHEMA.fields}
    assert isinstance(fields["amount"], DecimalType)
    assert fields["amount"].precision == 18
    assert fields["amount"].scale == 2

def test_payment_method_is_struct():
    fields = {f.name: f.dataType for f in TRANSACTION_SCHEMA.fields}
    payment_method = fields["payment_method"]
    assert isinstance(payment_method, StructType)
    sub_fields = {f.name: f.dataType for f in payment_method.fields}
    assert isinstance(sub_fields["type"], StringType)
    assert isinstance(sub_fields["card_brand"], StringType)
    assert isinstance(sub_fields["card_last4"], StringType)
    assert isinstance(sub_fields["bank_code"], StringType)

def test_metadata_is_map_type():
    fields = {f.name: f.dataType for f in TRANSACTION_SCHEMA.fields}
    assert isinstance(fields["metadata"], MapType)
    assert isinstance(fields["metadata"].keyType, StringType)
    assert isinstance(fields["metadata"].valueType, StringType)

def test_merchant_schema_scd2_fields():
    fields = {f.name: f.dataType for f in MERCHANT_SCHEMA.fields}
    assert "valid_from" in fields
    assert "valid_to" in fields
    assert "is_current" in fields
    assert isinstance(fields["valid_from"], TimestampType)
    assert isinstance(fields["valid_to"], TimestampType)
    assert isinstance(fields["is_current"], BooleanType)
    assert isinstance(fields["mcc_code"], StringType)

def test_device_user_ids_is_array():
    fields = {f.name: f.dataType for f in DEVICE_SCHEMA.fields}
    user_ids = fields["user_ids"]
    assert isinstance(user_ids, ArrayType)
    assert isinstance(user_ids.elementType, StringType)
