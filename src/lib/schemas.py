from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, DateType,
    DecimalType, IntegerType, BooleanType, ArrayType, MapType
)

# Nested schema for transaction payment_method
PAYMENT_METHOD_SCHEMA = StructType([
    StructField("type", StringType(), True),
    StructField("card_brand", StringType(), True),
    StructField("card_last4", StringType(), True),
    StructField("bank_code", StringType(), True)
])

# Schema for transactions
TRANSACTION_SCHEMA = StructType([
    StructField("txn_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("merchant_id", StringType(), True),
    StructField("txn_type", StringType(), True),
    StructField("amount", DecimalType(18, 2), True),
    StructField("currency", StringType(), True),
    StructField("txn_timestamp", TimestampType(), True),
    StructField("source_country", StringType(), True),
    StructField("dest_country", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("payment_method", PAYMENT_METHOD_SCHEMA, True),
    StructField("metadata", MapType(StringType(), StringType()), True),
    StructField("status", StringType(), True),
    StructField("failure_reason", StringType(), True),
    StructField("created_at", TimestampType(), True)
])

# Schema for merchants
MERCHANT_SCHEMA = StructType([
    StructField("merchant_id", StringType(), True),
    StructField("merchant_name", StringType(), True),
    StructField("mcc_code", StringType(), True),
    StructField("risk_category", StringType(), True),
    StructField("onboarding_date", DateType(), True),
    StructField("country", StringType(), True),
    StructField("is_verified", BooleanType(), True),
    StructField("valid_from", TimestampType(), True),
    StructField("valid_to", TimestampType(), True),
    StructField("is_current", BooleanType(), True)
])

# Schema for users
USER_SCHEMA = StructType([
    StructField("user_id", StringType(), True),
    StructField("email_hash", StringType(), True),
    StructField("phone_country_code", StringType(), True),
    StructField("registration_date", DateType(), True),
    StructField("kyc_level", StringType(), True),
    StructField("risk_score", IntegerType(), True),
    StructField("account_status", StringType(), True),
    StructField("user_country", StringType(), True),
    StructField("valid_from", TimestampType(), True),
    StructField("valid_to", TimestampType(), True),
    StructField("is_current", BooleanType(), True)
])

# Schema for devices
DEVICE_SCHEMA = StructType([
    StructField("device_id", StringType(), True),
    StructField("device_type", StringType(), True),
    StructField("os", StringType(), True),
    StructField("os_version", StringType(), True),
    StructField("browser", StringType(), True),
    StructField("screen_resolution", StringType(), True),
    StructField("timezone_offset", IntegerType(), True),
    StructField("language", StringType(), True),
    StructField("is_emulator", BooleanType(), True),
    StructField("is_rooted", BooleanType(), True),
    StructField("first_seen", TimestampType(), True),
    StructField("last_seen", TimestampType(), True),
    StructField("user_ids", ArrayType(StringType()), True)
])

# Schema for fraud labels
FRAUD_LABEL_SCHEMA = StructType([
    StructField("txn_id", StringType(), True),
    StructField("label", StringType(), True),
    StructField("fraud_type", StringType(), True),
    StructField("label_source", StringType(), True),
    StructField("label_date", DateType(), True),
    StructField("reviewer_id", StringType(), True)
])

# Schema for exchange rates
EXCHANGE_RATE_SCHEMA = StructType([
    StructField("rate_date", DateType(), True),
    StructField("rate_hour", IntegerType(), True),
    StructField("from_currency", StringType(), True),
    StructField("to_currency", StringType(), True),
    StructField("exchange_rate", DecimalType(10, 6), True),
    StructField("source", StringType(), True)
])
