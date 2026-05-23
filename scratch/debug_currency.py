import sys
from datetime import datetime, date, timezone
from decimal import Decimal
from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DateType, DecimalType, IntegerType
from src.lib.utils import get_spark_session
from src.lib.currency_converter import resolve_exchange_rate

def main():
    spark = get_spark_session("debug")
    
    schema_txns = StructType([
        StructField("txn_id", StringType(), True),
        StructField("amount", DecimalType(18, 2), True),
        StructField("currency", StringType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    schema_rates = StructType([
        StructField("rate_date", DateType(), True),
        StructField("rate_hour", IntegerType(), True),
        StructField("from_currency", StringType(), True),
        StructField("to_currency", StringType(), True),
        StructField("exchange_rate", DecimalType(10, 6), True)
    ])
    
    txns = spark.createDataFrame([
        Row(txn_id="TXN-EUR-D", amount=Decimal("10.00"), currency="EUR", txn_timestamp=datetime(2024, 1, 16, 5, 0, 0, tzinfo=timezone.utc))
    ], schema=schema_txns)
    
    rates = spark.createDataFrame([
        Row(rate_date=date(2024, 1, 15), rate_hour=0, from_currency="EUR", to_currency="USD", exchange_rate=Decimal("1.0875")),
        Row(rate_date=date(2024, 1, 15), rate_hour=10, from_currency="EUR", to_currency="USD", exchange_rate=Decimal("1.0882")),
        Row(rate_date=date(2024, 1, 16), rate_hour=0, from_currency="EUR", to_currency="USD", exchange_rate=Decimal("1.0890"))
    ], schema=schema_rates)
    
    print("=== TXNS ===")
    txns.show()
    
    print("=== RATES ===")
    rates.show()
    
    best = resolve_exchange_rate(txns, rates, "txn_timestamp", "currency")
    print("=== BEST ===")
    best.show()

if __name__ == "__main__":
    main()
