import os
import pytest
from src.lib.utils import get_spark_session
from src.jobs.stage1_ingestion import (
    ingest_transactions,
    ingest_merchants,
    ingest_users,
    ingest_devices,
    ingest_fraud_labels,
    ingest_exchange_rates
)

@pytest.fixture(scope="session")
def spark():
    """Create a SparkSession for the entire test session."""
    session = get_spark_session("ZTO-Pipeline-Test")
    yield session
    # We don't stop the session immediately if other tests might run in different contexts,
    # but session-scope cleanup can be done here.

@pytest.fixture(scope="session")
def sample_data_path():
    """Return the absolute path to the sample_data/ directory."""
    tests_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.abspath(os.path.join(tests_dir, "..", ".."))
    return os.path.join(project_root, "sample_data")

@pytest.fixture
def sample_transactions(spark, sample_data_path):
    """Load sample transactions as a DataFrame."""
    return ingest_transactions(spark, os.path.join(sample_data_path, "transactions"))

@pytest.fixture
def sample_merchants(spark, sample_data_path):
    """Load sample merchants as a DataFrame."""
    return ingest_merchants(spark, os.path.join(sample_data_path, "merchants", "merchants.csv"))

@pytest.fixture
def sample_users(spark, sample_data_path):
    """Load sample users as a DataFrame."""
    return ingest_users(spark, os.path.join(sample_data_path, "users", "users.json"))

@pytest.fixture
def sample_devices(spark, sample_data_path):
    """Load sample devices as a DataFrame."""
    return ingest_devices(spark, os.path.join(sample_data_path, "device_fingerprints", "devices.json"))

@pytest.fixture
def sample_fraud_labels(spark, sample_data_path):
    """Load sample fraud labels as a DataFrame."""
    return ingest_fraud_labels(spark, os.path.join(sample_data_path, "fraud_labels", "fraud_labels.csv"))

@pytest.fixture
def sample_exchange_rates(spark, sample_data_path):
    """Load sample exchange rates as a DataFrame."""
    return ingest_exchange_rates(spark, os.path.join(sample_data_path, "exchange_rates", "exchange_rates.csv"))
