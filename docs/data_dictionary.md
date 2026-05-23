# ZTO Transaction Analytics & Fraud Detection Pipeline Data Dictionary

This document defines the schema, types, and business descriptions of the staged and data quality tables generated during Phase 1.

---

## 1. Staged Transactions (`output/staged/transactions/`)

- **Format:** Parquet
- **Partitioning:** Partitioned daily by `txn_date` (format: `YYYY-MM-DD`)

| Column Name | PySpark Data Type | Description | Nullable |
|-------------|-------------------|-------------|----------|
| `txn_id` | StringType | Unique transaction identifier | No |
| `user_id` | StringType | Unique identifier of the user making the transaction | No |
| `merchant_id` | StringType | Unique identifier of the merchant receiving the payment | No |
| `amount` | DecimalType(18,2) | Transaction amount in source currency (negative values indicate refunds) | No |
| `currency` | StringType | 3-letter ISO currency code (e.g. USD, EUR) | No |
| `txn_timestamp` | TimestampType | Timestamp of the transaction in UTC | No |
| `source_country` | StringType | 2-letter ISO country code of source location | No |
| `dest_country` | StringType | 2-letter ISO country code of destination location | No |
| `channel` | StringType | Payment channel: mobile_app, web, api, pos | No |
| `device_id` | StringType | Associated device fingerprint reference | Yes |
| `payment_type` | StringType | Extracted from nested payment_method.type: card, bank_transfer, wallet, crypto | No |
| `card_brand` | StringType | Extracted from nested payment_method.card_brand (visa, mastercard, etc.) | Yes |
| `card_last4` | StringType | Extracted from nested payment_method.card_last4 (last 4 digits of card) | Yes |
| `bank_code` | StringType | Extracted from nested payment_method.bank_code (bank identifier) | Yes |
| `metadata` | MapType(StringType, StringType) | Arbitrary key-value metadata associated with the transaction | Yes |
| `status` | StringType | Transaction status: pending, completed, failed, reversed | No |
| `failure_reason` | StringType | Reason description if transaction failed | Yes |
| `created_at` | TimestampType | Ingestion creation timestamp in UTC | No |
| `is_potential_duplicate` | IntegerType | Flag indicating potential duplicate transaction (1 = duplicate, 0 = unique) | No |

---

## 2. Staged Merchants (`output/staged/merchants/`)

- **Format:** Parquet
- **Partitioning:** Unpartitioned (small dataset)

| Column Name | PySpark Data Type | Description | Nullable |
|-------------|-------------------|-------------|----------|
| `merchant_id` | StringType | Unique merchant identifier | No |
| `merchant_name` | StringType | Legal name of the merchant | No |
| `risk_category` | StringType | Assessed risk level: low, medium, high, critical | No |
| `mcc_code` | StringType | 4-digit Merchant Category Code (preserved as string for leading zeros) | No |
| `country` | StringType | 2-letter ISO country code | No |
| `valid_from` | TimestampType | SCD2 start validity timestamp (UTC) | No |
| `valid_to` | TimestampType | SCD2 end validity timestamp (UTC) | Yes |
| `is_current` | BooleanType | SCD2 flag indicating current active record version | No |

---

## 3. Staged Users (`output/staged/users/`)

- **Format:** Parquet
- **Partitioning:** Unpartitioned

| Column Name | PySpark Data Type | Description | Nullable |
|-------------|-------------------|-------------|----------|
| `user_id` | StringType | Unique user identifier | No |
| `risk_score` | IntegerType | User risk score (ranging from 0 to 1000) | No |
| `country` | StringType | 2-letter ISO country code of user registration | No |
| `valid_from` | TimestampType | SCD2 start validity timestamp (UTC) | No |
| `valid_to` | TimestampType | SCD2 end validity timestamp (UTC) | Yes |
| `is_current` | BooleanType | SCD2 flag indicating current active record version | No |

---

## 4. Staged Devices (`output/staged/devices/`)

- **Format:** Parquet
- **Partitioning:** Unpartitioned

| Column Name | PySpark Data Type | Description | Nullable |
|-------------|-------------------|-------------|----------|
| `device_id` | StringType | Unique device fingerprint reference | No |
| `user_ids` | ArrayType(StringType) | List of users associated with this device fingerprint | No |
| `device_type` | StringType | Type of device (e.g. mobile, desktop) | No |
| `os` | StringType | Operating system name | No |
| `browser` | StringType | Web browser name | Yes |
| `is_emulator` | BooleanType | Flag indicating if device is an emulator | No |
| `is_rooted` | BooleanType | Flag indicating if device is rooted/jailbroken | No |

---

## 5. Staged Fraud Labels (`output/staged/fraud_labels/`)

- **Format:** Parquet
- **Partitioning:** Unpartitioned

| Column Name | PySpark Data Type | Description | Nullable |
|-------------|-------------------|-------------|----------|
| `txn_id` | StringType | Unique transaction identifier matching transactions table | No |
| `is_fraud` | BooleanType | Flag indicating if transaction has been confirmed as fraud | No |
| `fraud_type` | StringType | Classification of fraud (e.g., account_takeover, chargeback) | Yes |
| `reviewer_id` | StringType | Identifier of the fraud analyst who reviewed the transaction | Yes |
| `label_date` | DateType | Date when the fraud label was set | No |

---

## 6. Staged Exchange Rates (`output/staged/exchange_rates/`)

- **Format:** Parquet
- **Partitioning:** Partitioned daily by `rate_date` (format: `YYYY-MM-DD`)

| Column Name | PySpark Data Type | Description | Nullable |
|-------------|-------------------|-------------|----------|
| `currency` | StringType | 3-letter ISO currency code | No |
| `exchange_rate` | DecimalType(10,6) | Conversion rate to USD (1 unit of currency = X USD) | No |
| `rate_hour` | IntegerType | Hour of the rate (0 to 23) | No |
| `rate_date` | DateType | Date of the exchange rate | No |

---

## 7. Data Quality Reports (`output/data_quality/stage1_dq_report/`)

- **Format:** Parquet
- **Partitioning:** Unpartitioned (Append-only logs)

| Column Name | PySpark Data Type | Description | Nullable |
|-------------|-------------------|-------------|----------|
| `check_name` | StringType | Name of the quality check performed | No |
| `source_table` | StringType | Name of the dataset/table validated | No |
| `records_checked` | LongType | Total count of rows evaluated | No |
| `records_failed` | LongType | Count of rows failing the validation constraints | No |
| `pass_rate` | DoubleType | Proportion of records that passed (0.0 to 1.0) | No |
| `threshold` | DoubleType | Required pass rate limit | No |
| `status` | StringType | Result status: PASSED or FAILED | No |
| `run_timestamp` | TimestampType | Execution timestamp of the quality checks | No |
