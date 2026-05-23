import sys
import os

# Set PYSPARK_PYTHON and PYSPARK_DRIVER_PYTHON to the current Python executable
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Add project root to python path to ensure src modules can be imported
sys.path.insert(0, os.path.abspath(os.path.dirname(__file__)))
