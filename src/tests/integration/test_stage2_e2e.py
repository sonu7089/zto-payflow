import os
import shutil
import pytest
from decimal import Decimal
from src.lib.utils import get_config
from src.jobs.stage1_ingestion import run_stage_1
from src.jobs.stage2_dimensions import run_stage_2
from src.lib.scd_handler import point_in_time_join
from src.lib.currency_converter import resolve_exchange_rate

@pytest.fixture(scope="module")
def setup_stage2_data(spark):
    """Orchestrates Stage 1 and Stage 2 runs to produce staged and dimension outputs."""
    cfg = get_config("local")
    raw_path = cfg["paths"]["raw"]
    staged_path = cfg["paths"]["staged"]
    output_path = cfg["paths"]["output"]
    quarantine_path = cfg["paths"]["quarantine"]
    
    # Clean up output directories first
    for p in [staged_path, output_path, quarantine_path]:
        if os.path.exists(p):
            try:
                shutil.rmtree(p)
            except Exception:
                pass
                
    # Run Stage 1 Ingestion
    run_stage_1(spark, raw_path, staged_path, cfg)
    
    # Run Stage 2 Dimensions validation and writing
    run_stage_2(spark, staged_path, output_path, cfg)
    
    yield cfg

def test_dimension_output_written(spark, setup_stage2_data):
    """Verifies that all processed dimension Parquet files and Stage 2 DQ report exist."""
    cfg = setup_stage2_data
    dim_path = os.path.join(cfg["paths"]["output"], "dimensions")
    
    assert os.path.exists(os.path.join(dim_path, "merchants"))
    assert os.path.exists(os.path.join(dim_path, "users"))
    assert os.path.exists(os.path.join(dim_path, "devices"))
    assert os.path.exists(os.path.join(dim_path, "exchange_rates"))
    
    # Assert Stage 2 DQ report is written
    dq_report_path = os.path.join(cfg["paths"]["output"], "data_quality", "stage2_dq_report")
    assert os.path.exists(dq_report_path)
    
    df_dq = spark.read.parquet(dq_report_path)
    assert df_dq.count() > 0

def test_merchant_pit_join_all_transactions(spark, setup_stage2_data):
    """Verifies point-in-time join logic against all transactions with merchant dimension."""
    cfg = setup_stage2_data
    staged_txns_path = os.path.join(cfg["paths"]["staged"], "transactions")
    dim_merchants_path = os.path.join(cfg["paths"]["output"], "dimensions", "merchants")
    
    txns = spark.read.parquet(staged_txns_path)
    merchants = spark.read.parquet(dim_merchants_path)
    
    # Perform PIT join with merchants
    enriched_merchants = point_in_time_join(
        fact_df=txns,
        dim_df=merchants,
        fact_time_col="txn_timestamp",
        dim_key_col="merchant_id",
        fact_key_col="merchant_id",
        dim_valid_from_col="valid_from",
        dim_valid_to_col="valid_to",
        select_dim_cols=["merchant_name", "risk_category"],
        prefix="mer_"
    )
    
    assert enriched_merchants.count() == 30
    
    # Assert specific transaction resolutions
    # TXN-20240115-003 for MER-002 (on 2024-01-15T10:45:12Z) should resolve to risk_category='high'
    txn_003 = enriched_merchants.filter("txn_id = 'TXN-20240115-003'").first()
    assert txn_003 is not None
    assert txn_003["mer_risk_category"] == "high"
    assert txn_003["mer_merchant_name"] == "GlobalTrade Ltd"

def test_user_pit_join_all_transactions(spark, setup_stage2_data):
    """Verifies point-in-time join logic against all transactions with user dimension."""
    cfg = setup_stage2_data
    staged_txns_path = os.path.join(cfg["paths"]["staged"], "transactions")
    dim_users_path = os.path.join(cfg["paths"]["output"], "dimensions", "users")
    
    txns = spark.read.parquet(staged_txns_path)
    users = spark.read.parquet(dim_users_path)
    
    # Perform PIT join with users
    enriched_users = point_in_time_join(
        fact_df=txns,
        dim_df=users,
        fact_time_col="txn_timestamp",
        dim_key_col="user_id",
        fact_key_col="user_id",
        dim_valid_from_col="valid_from",
        dim_valid_to_col="valid_to",
        select_dim_cols=["kyc_level", "risk_score"],
        prefix="usr_"
    )
    
    assert enriched_users.count() == 30
    
    # USR-004 transition happens at 2024-01-15T00:00:00Z.
    # TXN-20240115-005 is at 2024-01-15T12:00:15Z -> should resolve to kyc_level='enhanced', risk_score=650
    txn_005 = enriched_users.filter("txn_id = 'TXN-20240115-005'").first()
    assert txn_005 is not None
    assert txn_005["usr_kyc_level"] == "enhanced"
    assert txn_005["usr_risk_score"] == 650

def test_currency_conversion_all_transactions(spark, setup_stage2_data):
    """Verifies currency conversion resolution logic for all 30 transactions."""
    cfg = setup_stage2_data
    staged_txns_path = os.path.join(cfg["paths"]["staged"], "transactions")
    dim_rates_path = os.path.join(cfg["paths"]["output"], "dimensions", "exchange_rates")
    
    txns = spark.read.parquet(staged_txns_path)
    rates = spark.read.parquet(dim_rates_path)
    
    converted = resolve_exchange_rate(txns, rates, "txn_timestamp", "currency")
    
    assert converted.count() == 30
    
    # TXN-20240115-002: EUR, 89.99, txn_timestamp=2024-01-15 10:15:30
    # Expected rate: EUR -> USD at hour 6 (1.088200) -> type 'hourly'
    txn_002 = converted.filter("txn_id = 'TXN-20240115-002'").first()
    assert txn_002 is not None
    assert txn_002["rate_lookup_type"] == "hourly"
    assert txn_002["exchange_rate_used"] == Decimal("1.088200")
    assert txn_002["amount_usd"] == Decimal("97.93")

def test_usd_amounts_non_null_for_known_currencies(spark, setup_stage2_data):
    """Verifies that only known/supported currencies resolve to non-null USD amounts."""
    cfg = setup_stage2_data
    staged_txns_path = os.path.join(cfg["paths"]["staged"], "transactions")
    dim_rates_path = os.path.join(cfg["paths"]["output"], "dimensions", "exchange_rates")
    
    txns = spark.read.parquet(staged_txns_path)
    rates = spark.read.parquet(dim_rates_path)
    
    converted = resolve_exchange_rate(txns, rates, "txn_timestamp", "currency")
    
    # All 30 transactions in sample data should resolve to non-null USD because they use known currencies (USD, EUR, GBP, CAD)
    null_usd_txns = converted.filter("amount_usd IS NULL")
    assert null_usd_txns.count() == 0
