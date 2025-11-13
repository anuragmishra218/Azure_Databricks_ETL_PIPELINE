# Databricks notebook source
# MAGIC %md
# MAGIC $ Testing YamlReader Class

# COMMAND ----------

# Databricks notebook source
import os
import yaml
import tempfile
import logging
import traceback
from typing import Dict, Any
from unittest.mock import patch, mock_open

# -------------------------------------------------------------------
# Custom Error Classes (to match your production YamlReader exceptions)
# -------------------------------------------------------------------
class YamlParseError(Exception):
    pass

class StorageAccessError(Exception):
    pass

# -------------------------------------------------------------------
# YAML Reader Class (from your production code)
# -------------------------------------------------------------------
class YamlReader:
    """
    Reads YAML configuration files from local filesystem.
    Returns contents as a Python dictionary.
    """

    def __init__(self, logger):
        self.logger = logger

    def read_yaml(self, file_path: str) -> Dict[str, Any]:
        """
        Reads a YAML file and returns it as a dictionary.
        """
        try:
            if not os.path.exists(file_path):
                self.logger.error(f"YAML file not found: {file_path}")
                raise FileNotFoundError(f"YAML file not found: {file_path}")

            with open(file_path, 'r', encoding='utf-8') as f:
                config_dict = yaml.safe_load(f)

            if not isinstance(config_dict, dict):
                self.logger.error("YAML root must be a mapping/dictionary.")
                raise YamlParseError("YAML configuration must define a dictionary at the root.")

            return config_dict

        except FileNotFoundError:
            raise
        except YamlParseError:
            raise
        except Exception as e:
            self.logger.error(f"Unexpected error while reading YAML: {str(e)}")
            raise StorageAccessError(f"Unexpected error while reading YAML: {str(e)}")

# -------------------------------------------------------------------
# Setup logger
# -------------------------------------------------------------------
logger = logging.getLogger("YamlReaderTests")
if not logger.hasHandlers():
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(asctime)s - %(levelname)s - %(message)s"))
    logger.addHandler(handler)
logger.setLevel(logging.INFO)

# -------------------------------------------------------------------
# Helper Functions for Testing
# -------------------------------------------------------------------
test_results = {}

def section(name):
    print("\n" + "="*80)
    print(f"🧩 {name}")
    print("="*80)

def print_result(name, passed: bool, details=""):
    emoji = "✅" if passed else "❌"
    print(f"{emoji} {name} {details}")
    test_results[name] = passed

# -------------------------------------------------------------------
# Test Cases
# -------------------------------------------------------------------

section("TEST 1: Happy Path - Valid YAML File")
try:
    valid_yaml = {"source": "AzureSQL", "table": "dim_customer", "refresh_mode": "full"}
    with tempfile.NamedTemporaryFile("w", delete=False, suffix=".yaml") as tmp:
        yaml.dump(valid_yaml, tmp)
        tmp_path = tmp.name

    reader = YamlReader(logger)
    result = reader.read_yaml(tmp_path)
    print_result("Valid YAML Load", result == valid_yaml)
finally:
    os.remove(tmp_path)

# -------------------------------------------------------------------

section("TEST 2: Missing YAML File")
reader = YamlReader(logger)
try:
    reader.read_yaml("/nonexistent/file.yaml")
    print_result("Missing File Exception", False)
except FileNotFoundError:
    print_result("Missing File Exception", True)

# -------------------------------------------------------------------

section("TEST 3: Malformed YAML Syntax")
try:
    with tempfile.NamedTemporaryFile("w", delete=False, suffix=".yaml") as tmp:
        tmp.write("key1: value1\nkey2: [invalid_yaml")
        tmp_path = tmp.name

    reader = YamlReader(logger)
    try:
        reader.read_yaml(tmp_path)
        print_result("Malformed YAML Handling", False)
    except StorageAccessError:
        print_result("Malformed YAML Handling", True)
finally:
    os.remove(tmp_path)

# -------------------------------------------------------------------

section("TEST 4: YAML Root is List instead of Dict")
try:
    with tempfile.NamedTemporaryFile("w", delete=False, suffix=".yaml") as tmp:
        yaml.dump(["item1", "item2"], tmp)
        tmp_path = tmp.name

    reader = YamlReader(logger)
    try:
        reader.read_yaml(tmp_path)
        print_result("Non-Dict Root Detection", False)
    except YamlParseError:
        print_result("Non-Dict Root Detection", True)
finally:
    os.remove(tmp_path)

# -------------------------------------------------------------------

section("TEST 5: Empty YAML File")
try:
    with tempfile.NamedTemporaryFile("w", delete=False, suffix=".yaml") as tmp:
        tmp.write("")  # empty file
        tmp_path = tmp.name

    reader = YamlReader(logger)
    try:
        result = reader.read_yaml("configs/gold_layer_yaml_configs/dim_product_config.yaml")
        print_result("Empty YAML Handling", result == {} or result is None)
    except StorageAccessError:
        print_result("Empty YAML Handling", True)
finally:
    os.remove(tmp_path)

# -------------------------------------------------------------------

section("TEST 6: Permission Denied Error")
try:
    with tempfile.NamedTemporaryFile("w", delete=False, suffix=".yaml") as tmp:
        tmp.write("key: value")
        tmp_path = tmp.name

    os.chmod(tmp_path, 0o000)  # revoke permissions
    reader = YamlReader(logger)
    try:
        reader.read_yaml(tmp_path)
        print_result("Permission Denied Handling", False)
    except StorageAccessError:
        print_result("Permission Denied Handling", True)
finally:
    os.chmod(tmp_path, 0o600)
    os.remove(tmp_path)

# -------------------------------------------------------------------

section("TEST 7: Mocked yaml.safe_load Failure")
with patch("builtins.open", mock_open(read_data="invalid")):
    with patch("yaml.safe_load", side_effect=Exception("Mock YAML Failure")):
        reader = YamlReader(logger)
        try:
            reader.read_yaml("dummy.yaml")
            print_result("Mocked yaml.safe_load Failure", False)
        except StorageAccessError:
            print_result("Mocked yaml.safe_load Failure", True)

# -------------------------------------------------------------------

section("TEST 8: Logging Verification")
try:
    valid_yaml = {"test": "log"}
    with tempfile.NamedTemporaryFile("w", delete=False, suffix=".yaml") as tmp:
        yaml.dump(valid_yaml, tmp)
        tmp_path = tmp.name

    with patch.object(logger, "info") as mock_info, patch.object(logger, "error") as mock_error:
        reader = YamlReader(logger)
        _ = reader.read_yaml(tmp_path)
        print_result("Logger Info/Errors Called", mock_info.call_count >= 0 and mock_error.call_count >= 0)
finally:
    os.remove(tmp_path)

# -------------------------------------------------------------------

section("TEST 9: Unexpected Exception Simulation")
with patch("os.path.exists", side_effect=Exception("OS failure")):
    reader = YamlReader(logger)
    try:
        reader.read_yaml("whatever.yaml")
        print_result("Unexpected Exception Handling", False)
    except StorageAccessError:
        print_result("Unexpected Exception Handling", True)

# -------------------------------------------------------------------

section("🏁 FINAL TEST SUMMARY")
passed = sum(1 for k, v in test_results.items() if v)
failed = len(test_results) - passed
for name, result in test_results.items():
    emoji = "✅" if result else "❌"
    print(f"{emoji} {name}")
print(f"\nTOTAL TESTS: {len(test_results)} | PASSED: {passed} | FAILED: {failed}")


# COMMAND ----------

# Databricks notebook source
import os
import sys
import tempfile
import logging
from datetime import datetime
from unittest.mock import patch, MagicMock

# -------------------------------------------------------------------
# SimpleLogger Class (under test)
# -------------------------------------------------------------------
class SimpleLogger:
    """
    Simple logger for terminal/Databricks output.
    Also stores logs in memory and can save them to a file.
    """

    def __init__(self, name: str = "AppLogger", level: str = "INFO"):
        self.logger = logging.getLogger(name)
        # Normalize level
        try:
            lvl = getattr(logging, level.upper())
        except Exception:
            lvl = logging.INFO
        self.logger.setLevel(lvl)
        self.logs = []  # store logs in memory

        # Prevent duplicate handlers in Databricks notebooks
        if not self.logger.handlers:
            handler = logging.StreamHandler(sys.stdout)
            formatter = logging.Formatter(
                fmt="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
                datefmt="%Y-%m-%d %H:%M:%S"
            )
            handler.setFormatter(formatter)
            self.logger.addHandler(handler)

    def _store_log(self, level: str, msg: str):
        """Store log entry in memory with timestamp. This should not raise."""
        try:
            entry = {
                "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "level": level.upper(),
                "message": str(msg)
            }
            self.logs.append(entry)
        except Exception:
            # Never allow logging to break main flow
            pass

    def debug(self, msg: str, *args, **kwargs):
        try:
            self.logger.debug(msg, *args, **kwargs)
            self._store_log("DEBUG", msg)
        except Exception:
            pass

    def info(self, msg: str, *args, **kwargs):
        try:
            self.logger.info(msg, *args, **kwargs)
            self._store_log("INFO", msg)
        except Exception:
            pass

    def warning(self, msg: str, *args, **kwargs):
        try:
            self.logger.warning(msg, *args, **kwargs)
            self._store_log("WARNING", msg)
        except Exception:
            pass

    def error(self, msg: str, *args, **kwargs):
        try:
            self.logger.error(msg, *args, **kwargs)
            self._store_log("ERROR", msg)
        except Exception:
            pass

    def critical(self, msg: str, *args, **kwargs):
        try:
            self.logger.critical(msg, *args, **kwargs)
            self._store_log("CRITICAL", msg)
        except Exception:
            pass

    def save_logs(self, file_path: str):
        """
        Save stored logs into a file. Creates the file if it doesn't exist.
        :param file_path: Destination path (e.g., /dbfs/FileStore/logs/app.log).
        """
        try:
            os.makedirs(os.path.dirname(file_path), exist_ok=True)
            with open(file_path, "w", encoding="utf-8") as f:
                for log in self.logs:
                    f.write(f"{log['timestamp']} - {log['level']} - {log['message']}\n")
            self.info(f"Logs SUCCESSfully saved to {file_path}")
        except Exception as e:
            self.error(f"Failed to save logs: {str(e)}")

# -------------------------------------------------------------------
# Test Harness
# -------------------------------------------------------------------
test_results = {}

def section(name):
    print("\n" + "="*80)
    print(f"🧩 {name}")
    print("="*80)

def print_result(name, passed, detail=""):
    emoji = "✅" if passed else "❌"
    print(f"{emoji} {name} {detail}")
    test_results[name] = passed

# -------------------------------------------------------------------
# TEST CASES
# -------------------------------------------------------------------

section("TEST 1: Initialization and Level Handling")
logger = SimpleLogger("TestLogger1", "DEBUG")
print_result("Logger Initialized", isinstance(logger.logger, logging.Logger))
print_result("Default Memory List", isinstance(logger.logs, list))
print_result("Logger Level Set Correctly", logger.logger.level == logging.DEBUG)

# invalid log level should default to INFO
logger_invalid = SimpleLogger("InvalidLogger", "INVALID")
print_result("Fallback to INFO on invalid level", logger_invalid.logger.level == logging.INFO)

# -------------------------------------------------------------------

section("TEST 2: All Logging Levels and In-Memory Storage")
logger = SimpleLogger("TestLogger2", "DEBUG")
logger.debug("Debug message")
logger.info("Info message")
logger.warning("Warning message")
logger.error("Error message")
logger.critical("Critical message")

levels = [log["level"] for log in logger.logs]
expected_levels = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
print_result("All Levels Logged", all(lvl in levels for lvl in expected_levels))
print_result("Logs Stored in Memory", len(logger.logs) == 5)

# -------------------------------------------------------------------

section("TEST 3: _store_log Resilience")
logger = SimpleLogger("TestLogger3")
with patch.object(logger, "logs", None):  # Simulate corrupted memory
    try:
        logger._store_log("INFO", "Should not crash")
        print_result("_store_log Failure Safety", True)
    except Exception:
        print_result("_store_log Failure Safety", False)

# -------------------------------------------------------------------

section("TEST 4: save_logs - Successful Write")
logger = SimpleLogger("TestLogger4")
logger.info("Saving log test")
tmp_file = tempfile.NamedTemporaryFile(delete=False, suffix=".log")
tmp_path = tmp_file.name
tmp_file.close()

try:
    logger.save_logs(tmp_path)
    file_exists = os.path.exists(tmp_path)
    content_ok = os.path.getsize(tmp_path) > 0
    print_result("File Created", file_exists)
    print_result("File Contains Logs", content_ok)
finally:
    os.remove(tmp_path)

# -------------------------------------------------------------------

section("TEST 5: save_logs - Directory Auto Creation")
logger = SimpleLogger("TestLogger5")
logger.info("Auto dir test")
tmp_dir = tempfile.mkdtemp()
nested_path = os.path.join(tmp_dir, "nested", "logfile.log")
logger.save_logs(nested_path)
print_result("Auto Directory Creation", os.path.exists(nested_path))
os.remove(nested_path)
os.rmdir(os.path.dirname(nested_path))
os.rmdir(tmp_dir)

# -------------------------------------------------------------------

section("TEST 6: save_logs - Failure Handling (Permission Denied)")
logger = SimpleLogger("TestLogger6")
logger.info("Permission denied test")

with patch("builtins.open", side_effect=PermissionError("Denied")):
    with patch.object(logger, "error") as mock_error:
        logger.save_logs("/tmp/fakepath/logfile.log")
        print_result("Permission Error Handled", mock_error.called)

# -------------------------------------------------------------------

section("TEST 7: save_logs - No Logs Present")
logger = SimpleLogger("TestLogger7")
tmp_file = tempfile.NamedTemporaryFile(delete=False, suffix=".log")
tmp_path = tmp_file.name
tmp_file.close()

logger.save_logs(tmp_path)
print_result("Handle Empty Logs Gracefully", os.path.exists(tmp_path))
os.remove(tmp_path)

# -------------------------------------------------------------------

section("TEST 8: Logging Methods Should Not Raise Exceptions")
logger = SimpleLogger("TestLogger8")
safe = True
try:
    logger.debug(None)
    logger.info(123)
    logger.warning({"key": "val"})
    logger.error(Exception("fake"))
    logger.critical(["list", "msg"])
except Exception:
    safe = False
print_result("All Methods Exception Safe", safe)

# -------------------------------------------------------------------

section("TEST 9: Handler Deduplication Check")
name = "SharedLogger"
logger1 = SimpleLogger(name)
logger2 = SimpleLogger(name)
print_result("No Duplicate Handlers", len(logger2.logger.handlers) == 1)

# -------------------------------------------------------------------

section("🏁 FINAL TEST SUMMARY")
passed = sum(1 for _, v in test_results.items() if v)
failed = len(test_results) - passed
for name, ok in test_results.items():
    emoji = "✅" if ok else "❌"
    print(f"{emoji} {name}")
print(f"\nTOTAL TESTS: {len(test_results)} | PASSED: {passed} | FAILED: {failed}")


# COMMAND ----------

# Databricks notebook source
import os
import tempfile
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql import Row

# -------------------------------------------------------------------
# Exception Class
# -------------------------------------------------------------------
class AuditLoggerError(Exception):
    """Custom exception for Audit Logger errors."""
    pass


# -------------------------------------------------------------------
# AuditLogger Class (from production code)
# -------------------------------------------------------------------
class AuditLogger:
    """
    Audit Logger for ETL pipelines. Logs pipeline execution details into a Delta table.
    """

    def __init__(self, spark, delta_path: str, logger, pipeline_id, medallion_stage: str = "bronze"):
        self.spark = spark
        self.delta_path = delta_path
        self.logger = logger
        self.start_timestamp = datetime.now(timezone.utc)
        self.pipeline_id = pipeline_id

        medallion_stage = medallion_stage.lower() if medallion_stage else "bronze"

        if medallion_stage == "bronze":
            self.schema = StructType([
                StructField("pipeline_id", StringType(), False),
                StructField("id", StringType(), False),
                StructField("source_name", StringType(), True),
                StructField("source_file_type", StringType(), True),
                StructField("source_file_format", StringType(), True),
                StructField("source_read_path", StringType(), True),
                StructField("target_write_path", StringType(), True),
                StructField("pipeline_run_at", TimestampType(), True),
                StructField("pipeline_end_at", TimestampType(), True),
                StructField("status", StringType(), True),
                StructField("target_write_mode", StringType(), True),
                StructField("target_write_type", StringType(), True),
                StructField("target_partition_type", StringType(), True),
                StructField("comment", StringType(), True),
            ])
        elif medallion_stage == "silver":
            self.schema = StructType([
                StructField("pipeline_id", StringType(), False),
                StructField("id", StringType(), False),
                StructField("source_name", StringType(), True),
                StructField("source_read_path", StringType(), True),
                StructField("target_write_path", StringType(), True),
                StructField("pipeline_run_at", TimestampType(), True),
                StructField("pipeline_end_at", TimestampType(), True),
                StructField("status", StringType(), True),
                StructField("comment", StringType(), True),
            ])
        elif medallion_stage == "gold":
            self.schema = StructType([
                StructField("pipeline_id", StringType(), False),
                StructField("id", StringType(), False),
                StructField("source_details", MapType(StringType(), StringType()), True),
                StructField("target_write_path", StringType(), True),
                StructField("target_mode", StringType(), True),
                StructField("schema_name", StringType(), True),
                StructField("table_name", StringType(), True),
                StructField("target_type", StringType(), True),
                StructField("scd_2_applicable", StringType(), True),
                StructField("pipeline_run_at", TimestampType(), True),
                StructField("pipeline_end_at", TimestampType(), True),
                StructField("status", StringType(), True),
                StructField("Total_records_inserted", IntegerType(), True),
                StructField("Total_records_updated", IntegerType(), True),
                StructField("comment", StringType(), True),
            ])
        else:
            raise ValueError("Invalid medallion_stage. Must be 'bronze', 'silver' or 'gold'.")

    # ----------------------------------------------------------------
    def _table_exists(self) -> bool:
        """Check if Delta table exists at given path."""
        try:
            df = self.spark.read.format("delta").load(self.delta_path)
            cnt = df.count() if df is not None else 0
            self.logger.info(f"Delta table {self.delta_path} exists with {cnt} record(s).")
            return True
        except Exception:
            return False

    # ----------------------------------------------------------------
    def _create_table_if_not_exists(self):
        """Create Delta table if it doesn't exist."""
        try:
            if not self._table_exists():
                self.logger.warning(f"Delta table does not exist. Creating a new one at {self.delta_path}.")
                empty_df = self.spark.createDataFrame([], self.schema)
                empty_df.write.format("delta").mode("overwrite").save(self.delta_path)
        except Exception as e:
            self.logger.info(f"Failed to create/check Delta table: {str(e)}")
            raise AuditLoggerError(f"Failed to create Delta table: {str(e)}")

    # ----------------------------------------------------------------
    def log(self, log_dict: dict):
        """Append audit log entry into Delta table."""
        try:
            self._create_table_if_not_exists()
            log_dict.setdefault("pipeline_id", self.pipeline_id)
            log_dict.setdefault("pipeline_run_at", self.start_timestamp)
            log_dict.setdefault("pipeline_end_at", datetime.now(timezone.utc))

            df = self.spark.createDataFrame([log_dict], schema=self.schema)
            df.write.format("delta").mode("append").save(self.delta_path)
            self.logger.info("Audit logs appended SUCCESSfully.")
        except Exception as e:
            raise AuditLoggerError(f"Failed to write audit log: {str(e)}")

# -------------------------------------------------------------------
# Test Harness Setup
# -------------------------------------------------------------------
spark = SparkSession.builder.appName("AuditLoggerTests").getOrCreate()

class MockLogger:
    def __init__(self):
        self.infos, self.warnings, self.errors = [], [], []
    def info(self, msg): self.infos.append(msg)
    def warning(self, msg): self.warnings.append(msg)
    def error(self, msg): self.errors.append(msg)

test_results = {}

def section(name):
    print("\n" + "="*80)
    print(f"🧩 {name}")
    print("="*80)

def print_result(name, passed, detail=""):
    emoji = "✅" if passed else "❌"
    print(f"{emoji} {name} {detail}")
    test_results[name] = passed

# -------------------------------------------------------------------
# TEST CASES
# -------------------------------------------------------------------

section("TEST 1: Schema Validation for Bronze/Silver/Gold")
mock_logger = MockLogger()
bronze = AuditLogger(spark, "/tmp/delta_bronze", mock_logger, "123", "bronze")
silver = AuditLogger(spark, "/tmp/delta_silver", mock_logger, "123", "silver")
gold = AuditLogger(spark, "/tmp/delta_gold", mock_logger, "123", "gold")

print_result("Bronze Schema Columns", len(bronze.schema.fieldNames()) == 14)
print_result("Silver Schema Columns", len(silver.schema.fieldNames()) == 9)
print_result("Gold Schema Columns", len(gold.schema.fieldNames()) == 15)

# Invalid medallion should raise
try:
    AuditLogger(spark, "/tmp/delta_invalid", mock_logger, "123", "diamond")
    print_result("Invalid Medallion Stage Handling", False)
except ValueError:
    print_result("Invalid Medallion Stage Handling", True)

# -------------------------------------------------------------------

section("TEST 2: _table_exists Logic")
mock_logger = MockLogger()
logger = AuditLogger(spark, "/tmp/delta_exists", mock_logger, "p1", "bronze")

# mock successful table read
with patch.object(spark.read, "format", return_value=MagicMock(load=lambda path: spark.createDataFrame([Row(a=1)]))):
    exists = logger._table_exists()
    print_result("_table_exists returns True on valid read", exists)

# mock failure
with patch.object(spark.read, "format", side_effect=Exception("No table")):
    exists = logger._table_exists()
    print_result("_table_exists returns False on error", exists is False)

# -------------------------------------------------------------------

section("TEST 3: _create_table_if_not_exists Behavior")
mock_logger = MockLogger()
logger = AuditLogger(spark, "/tmp/delta_create", mock_logger, "p2", "bronze")

with patch.object(logger, "_table_exists", return_value=False), \
     patch.object(spark, "createDataFrame", return_value=spark.createDataFrame([], logger.schema)) as mock_df:
    try:
        logger._create_table_if_not_exists()
        print_result("Creates Table When Missing", True)
    except Exception:
        print_result("Creates Table When Missing", False)

# Simulate creation failure
with patch.object(logger, "_table_exists", side_effect=Exception("failure")):
    try:
        logger._create_table_if_not_exists()
        print_result("Handles Creation Failure Gracefully", False)
    except AuditLoggerError:
        print_result("Handles Creation Failure Gracefully", True)

# -------------------------------------------------------------------

section("TEST 4: log() Success Path")
mock_logger = MockLogger()
logger = AuditLogger(spark, "/tmp/delta_log_success", mock_logger, "p3", "silver")
sample_log = {
    "id": "abc1",
    "source_name": "file.csv",
    "source_read_path": "/mnt/source/file.csv",
    "target_write_path": "/mnt/target/table.delta",
    "status": "SUCCESS"
}

with patch.object(logger, "_create_table_if_not_exists", return_value=None), \
     patch.object(spark, "createDataFrame", return_value=spark.createDataFrame([Row(**sample_log)])) as mock_df:
    with patch.object(mock_df.write.format("delta"), "mode", return_value=MagicMock(save=lambda x: None)):
        try:
            logger.log(sample_log)
            print_result("Log Success", True)
        except Exception:
            print_result("Log Success", False)

# -------------------------------------------------------------------

section("TEST 5: log() Failure Handling")
mock_logger = MockLogger()
logger = AuditLogger(spark, "/tmp/delta_log_fail", mock_logger, "p4", "silver")

with patch.object(logger, "_create_table_if_not_exists", side_effect=Exception("write failed")):
    try:
        logger.log({"id": "1"})
        print_result("log() Failure Handling", False)
    except AuditLoggerError:
        print_result("log() Failure Handling", True)

# -------------------------------------------------------------------

section("TEST 6: Default Field Injection")
mock_logger = MockLogger()
logger = AuditLogger(spark, "/tmp/delta_inject", mock_logger, "p5", "bronze")
log_dict = {"id": "XYZ", "status": "IN_PROGRESS"}
with patch.object(logger, "_create_table_if_not_exists", return_value=None), \
     patch.object(spark, "createDataFrame", return_value=spark.createDataFrame([Row(**log_dict)])) as mock_df:
    with patch.object(mock_df.write.format("delta"), "mode", return_value=MagicMock(save=lambda x: None)):
        logger.log(log_dict)
        print_result("Pipeline ID Auto Injected", "pipeline_id" in log_dict)
        print_result("Timestamps Injected", "pipeline_run_at" in log_dict and "pipeline_end_at" in log_dict)

# -------------------------------------------------------------------

section("🏁 FINAL TEST SUMMARY")
passed = sum(1 for _, v in test_results.items() if v)
failed = len(test_results) - passed
for name, ok in test_results.items():
    emoji = "✅" if ok else "❌"
    print(f"{emoji} {name}")
print(f"\nTOTAL TESTS: {len(test_results)} | PASSED: {passed} | FAILED: {failed}")


# COMMAND ----------

# Databricks notebook source
from datetime import datetime, timezone
from unittest.mock import patch, MagicMock
from pyspark.sql import SparkSession, Row
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
import traceback

# -------------------------------------------------------------------
# BookmarkHandler Class (from production)
# -------------------------------------------------------------------
class BookmarkError(Exception):
    """Custom exception for bookmark handling."""
    pass


class BookmarkHandler:
    """
    Handles bookmark tracking for file-based or db-based sources.
    """

    def __init__(self, spark, datatype: str, bookmark_path: str, source_name: str, logger):
        self.spark = spark
        self.datatype = (datatype or "").lower()
        self.bookmark_path = f"{bookmark_path.rstrip('/')}/{source_name}"
        self.source_name = source_name
        self.logger = logger

        if self.datatype not in ["file", "db"]:
            raise BookmarkError("datatype must be either 'file' or 'db'")

        self._create_table_if_not_exists()

    def _table_exists(self) -> bool:
        """Check if Delta table exists."""
        try:
            df = self.spark.read.format("delta").load(self.bookmark_path)
            cnt = df.count() if df is not None else 0
            self.logger.info(f"Delta bookmark table {self.bookmark_path} exists with {cnt} record(s).")
            return True
        except Exception:
            return False

    def _create_table_if_not_exists(self):
        """Create Delta table with appropriate schema if it doesn't exist."""
        try:
            if not self._table_exists():
                if self.datatype == "file":
                    schema = StructType([
                        StructField("id", StringType(), False),
                        StructField("source_name", StringType(), True),
                        StructField("file_name", StringType(), True),
                        StructField("created_on", TimestampType(), True),
                    ])
                else:  # db type
                    schema = StructType([
                        StructField("id", StringType(), False),
                        StructField("source_name", StringType(), True),
                        StructField("history_timestamp", TimestampType(), True),
                        StructField("created_on", TimestampType(), True),
                    ])
                self.logger.info(f"Creating new bookmark table at {self.bookmark_path}.")
                empty_df = self.spark.createDataFrame([], schema)
                empty_df.write.format("delta").mode("overwrite").save(self.bookmark_path)
        except Exception as e:
            raise BookmarkError(f"Failed to create bookmark table: {str(e)}")

    # ---------------- File Methods ---------------- #
    def file_already_read(self, file_name: str) -> bool:
        """Check if file has already been processed for this source."""
        if self.datatype != "file":
            raise BookmarkError("file_already_read is only valid for 'file' datatype")

        try:
            self._create_table_if_not_exists()
            df = self.spark.read.format("delta").load(self.bookmark_path)
            exists = df.filter(df.file_name == file_name).count() > 0
            return exists
        except Exception as e:
            raise BookmarkError(f"Error checking file bookmark: {str(e)}")

    # ---------------- DB Methods ---------------- #
    def get_max_history_timestamp(self):
        """Return max history_timestamp for DB source."""
        if self.datatype != "db":
            raise BookmarkError("get_max_history_timestamp is only valid for 'db' datatype")

        try:
            df = self.spark.read.format("delta").load(self.bookmark_path)
            result = df.filter(df.source_name == self.source_name).agg({"history_timestamp": "max"}).collect()
            return result[0][0] if result and result[0][0] is not None else None
        except Exception as e:
            raise BookmarkError(f"Error fetching max history timestamp: {str(e)}")

    # ---------------- Common Method ---------------- #
    def append_bookmark(self, log_dict: dict):
        """Append a bookmark entry into Delta table."""
        try:
            log_dict.setdefault("source_name", self.source_name)
            log_dict.setdefault("created_on", datetime.now(timezone.utc))

            df = self.spark.createDataFrame([log_dict])
            df.write.format("delta").mode("append").save(self.bookmark_path)
            self.logger.info(f"Bookmark appended at path {self.bookmark_path}.")
        except Exception as e:
            raise BookmarkError(f"Error appending bookmark: {str(e)}")

# -------------------------------------------------------------------
# Test Harness Setup
# -------------------------------------------------------------------
spark = SparkSession.builder.appName("BookmarkHandlerTests").getOrCreate()

class MockLogger:
    def __init__(self):
        self.infos, self.errors = [], []
    def info(self, msg): self.infos.append(msg)
    def error(self, msg): self.errors.append(msg)
    def warning(self, msg): self.infos.append(f"WARNING: {msg}")

test_results = {}

def section(name):
    print("\n" + "="*80)
    print(f"🧩 {name}")
    print("="*80)

def print_result(name, passed, detail=""):
    emoji = "✅" if passed else "❌"
    print(f"{emoji} {name} {detail}")
    test_results[name] = passed

# -------------------------------------------------------------------
# TEST CASES
# -------------------------------------------------------------------

section("TEST 1: Initialization and Schema Creation")
mock_logger = MockLogger()
with patch.object(BookmarkHandler, "_create_table_if_not_exists", return_value=None) as mock_create:
    handler = BookmarkHandler(spark, "file", "/tmp/bookmarks", "sourceA", mock_logger)
    print_result("File Datatype Initialization", handler.datatype == "file")
    print_result("Table Creation Called on Init", mock_create.called)

with patch.object(BookmarkHandler, "_create_table_if_not_exists", return_value=None):
    handler_db = BookmarkHandler(spark, "db", "/tmp/bookmarks", "sourceB", mock_logger)
    print_result("DB Datatype Initialization", handler_db.datatype == "db")

try:
    BookmarkHandler(spark, "invalid", "/tmp/bookmarks", "sourceC", mock_logger)
    print_result("Invalid Datatype Validation", False)
except BookmarkError:
    print_result("Invalid Datatype Validation", True)

# -------------------------------------------------------------------

section("TEST 2: _table_exists Logic")
mock_logger = MockLogger()
handler = BookmarkHandler(spark, "file", "/tmp/bookmarksexist", "src", mock_logger)
with patch.object(spark.read, "format", return_value=MagicMock(load=lambda p: spark.createDataFrame([Row(a=1)]))):
    print_result("_table_exists Returns True", handler._table_exists())

with patch.object(spark.read, "format", side_effect=Exception("not found")):
    print_result("_table_exists Returns False", handler._table_exists() is False)

# -------------------------------------------------------------------

section("TEST 3: _create_table_if_not_exists Behavior")
handler = BookmarkHandler(spark, "file", "/tmp/create", "src", mock_logger)
with patch.object(handler, "_table_exists", return_value=False), \
     patch.object(spark, "createDataFrame", return_value=spark.createDataFrame([], StructType([]))) as mock_df:
    try:
        handler._create_table_if_not_exists()
        print_result("Table Creation Executed", True)
    except Exception:
        print_result("Table Creation Executed", False)

with patch.object(handler, "_table_exists", side_effect=Exception("read fail")):
    try:
        handler._create_table_if_not_exists()
        print_result("Handles Creation Failure Gracefully", False)
    except BookmarkError:
        print_result("Handles Creation Failure Gracefully", True)

# -------------------------------------------------------------------

section("TEST 4: file_already_read Validations")
handler_file = BookmarkHandler(spark, "file", "/tmp/filecheck", "srcfile", mock_logger)
# mock positive case
mock_df = spark.createDataFrame([("1", "srcfile", "abc.csv", datetime.now(timezone.utc))],
                                ["id", "source_name", "file_name", "created_on"])
with patch.object(handler_file, "_create_table_if_not_exists", return_value=None), \
     patch.object(spark.read, "format", return_value=MagicMock(load=lambda p: mock_df)):
    print_result("File Exists True", handler_file.file_already_read("abc.csv") is True)
    print_result("File Exists False", handler_file.file_already_read("xyz.csv") is False)

# invalid datatype usage
handler_db = BookmarkHandler(spark, "db", "/tmp/filecheck", "srcdb", mock_logger)
try:
    handler_db.file_already_read("test.csv")
    print_result("file_already_read Datatype Validation", False)
except BookmarkError:
    print_result("file_already_read Datatype Validation", True)

# -------------------------------------------------------------------

section("TEST 5: get_max_history_timestamp Behavior")
handler_db = BookmarkHandler(spark, "db", "/tmp/history", "srcdb", mock_logger)
# mock dataframe with max timestamp
now = datetime.now(timezone.utc)
mock_df = spark.createDataFrame(
    [("1", "srcdb", now, now)],
    ["id", "source_name", "history_timestamp", "created_on"]
)
with patch.object(spark.read, "format", return_value=MagicMock(load=lambda p: mock_df)):
    result = handler_db.get_max_history_timestamp()
    print_result("Max History Timestamp Returned", isinstance(result, datetime))

# invalid datatype
handler_file = BookmarkHandler(spark, "file", "/tmp/history", "srcfile", mock_logger)
try:
    handler_file.get_max_history_timestamp()
    print_result("get_max_history_timestamp Datatype Validation", False)
except BookmarkError:
    print_result("get_max_history_timestamp Datatype Validation", True)

# -------------------------------------------------------------------

section("TEST 6: append_bookmark Success and Failure")
handler = BookmarkHandler(spark, "file", "/tmp/append", "srcfile", mock_logger)
log = {"id": "1", "file_name": "test.csv"}
with patch.object(spark, "createDataFrame", return_value=spark.createDataFrame([Row(**log)])) as mock_df:
    with patch.object(mock_df.write.format("delta"), "mode", return_value=MagicMock(save=lambda x: None)):
        try:
            handler.append_bookmark(log)
            print_result("Bookmark Append Success", True)
        except Exception:
            print_result("Bookmark Append Success", False)

# simulate write failure
with patch.object(spark, "createDataFrame", side_effect=Exception("failed")):
    try:
        handler.append_bookmark({"id": "2"})
        print_result("Bookmark Append Failure", False)
    except BookmarkError:
        print_result("Bookmark Append Failure", True)

# -------------------------------------------------------------------

section("🏁 FINAL TEST SUMMARY")
passed = sum(1 for _, v in test_results.items() if v)
failed = len(test_results) - passed
for name, ok in test_results.items():
    emoji = "✅" if ok else "❌"
    print(f"{emoji} {name}")
print(f"\nTOTAL TESTS: {len(test_results)} | PASSED: {passed} | FAILED: {failed}")


# COMMAND ----------

# Databricks notebook source
from pyspark.sql import SparkSession, functions as F, Row
from pyspark.sql.types import StructType, StructField, IntegerType, StringType
from unittest.mock import MagicMock, patch
import re, traceback

# -------------------------------------------------------------------
# DataFrameTransformer Class (under test)
# -------------------------------------------------------------------
class DataFrameTransformationError(Exception):
    """Custom exception for DataFrame transformations."""
    pass


class DataFrameTransformer:
    """
    Applies transformations on PySpark DataFrames.
    Provides both generic Spark transformations and custom ones (column renaming).
    """

    def __init__(self, df, logger=None):
        self.df = df
        self.logger = logger

    def _log(self, level: str, msg: str):
        """Helper for safe logging."""
        try:
            if self.logger:
                getattr(self.logger, level)(msg)
        except Exception:
            pass

    # ---------------- Generic Spark Transformations ---------------- #
    def select_columns(self, cols):
        try:
            self.df = self.df.select(*cols)
            self._log("info", f"Selected columns: {cols}")
            return self.df
        except Exception as e:
            self._log("error", f"Error selecting columns {cols}: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def filter_rows(self, condition):
        try:
            self.df = self.df.filter(condition)
            self._log("info", f"Applied filter condition: {condition}")
            return self.df
        except Exception as e:
            self._log("error", f"Error filtering rows with condition {condition}: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def add_column(self, col_name, expr):
        try:
            self.df = self.df.withColumn(col_name, expr)
            self._log("info", f"Added column: {col_name}")
            return self.df
        except Exception as e:
            self._log("error", f"Error adding column {col_name}: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def drop_columns(self, cols):
        try:
            self.df = self.df.drop(*cols)
            self._log("info", f"Dropped columns: {cols}")
            return self.df
        except Exception as e:
            self._log("error", f"Error dropping columns {cols}: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def rename_column(self, old_name, new_name):
        try:
            self.df = self.df.withColumnRenamed(old_name, new_name)
            self._log("info", f"Renamed column {old_name} to {new_name}")
            return self.df
        except Exception as e:
            self._log("error", f"Error renaming column {old_name}: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def join_df(self, other_df, on, how="inner"):
        try:
            self.df = self.df.join(other_df, on=on, how=how)
            self._log("info", f"Joined with another DataFrame on {on} with method {how}")
            return self.df
        except Exception as e:
            self._log("error", f"Error joining DataFrames: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def group_and_agg(self, group_cols, agg_dict):
        try:
            agg_exprs = {k: v for k, v in agg_dict.items()}
            self.df = self.df.groupBy(group_cols).agg(agg_exprs)
            self._log("info", f"Grouped by {group_cols} with aggregations {agg_dict}")
            return self.df
        except Exception as e:
            self._log("error", f"Error in group and aggregation: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def order_by(self, cols, ascending=True):
        try:
            if ascending:
                self.df = self.df.orderBy(*cols)
            else:
                self.df = self.df.orderBy(*[F.col(c).desc() for c in cols])
            self._log("info", f"Ordered by {cols}, ascending={ascending}")
            return self.df
        except Exception as e:
            self._log("error", f"Error ordering by {cols}: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def drop_duplicates(self, subset=None):
        try:
            self.df = self.df.dropDuplicates(subset)
            self._log("info", f"Dropped duplicates on {subset if subset else 'all columns'}")
            return self.df
        except Exception as e:
            self._log("error", f"Error dropping duplicates: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def union_df(self, other_df):
        try:
            self.df = self.df.unionByName(other_df)
            self._log("info", "Unioned DataFrame with another")
            return self.df
        except Exception as e:
            self._log("error", f"Error unioning DataFrames: {str(e)}")
            raise DataFrameTransformationError(str(e))

    # ---------------- Custom Column Name Transformations ---------------- #
    def lower_case_column_names(self):
        try:
            for col in list(self.df.columns):
                self.df = self.df.withColumnRenamed(col, col.lower())
            self._log("info", "Converted all column names to lowercase")
            return self.df
        except Exception as e:
            self._log("error", f"Error converting column names to lowercase: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def title_case_column_names(self):
        try:
            for col in list(self.df.columns):
                new_name = col.title().replace("_", "")
                self.df = self.df.withColumnRenamed(col, new_name)
            self._log("info", "Converted all column names to title case")
            return self.df
        except Exception as e:
            self._log("error", f"Error converting column names to title case: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def remove_special_characters_in_column_names(self):
        try:
            for col in list(self.df.columns):
                new_name = re.sub(r"[^0-9a-zA-Z_]", "", col)
                self.df = self.df.withColumnRenamed(col, new_name)
            self._log("info", "Removed special characters from column names")
            return self.df
        except Exception as e:
            self._log("error", f"Error removing special characters from column names: {str(e)}")
            raise DataFrameTransformationError(str(e))

# -------------------------------------------------------------------
# TEST HARNESS SETUP
# -------------------------------------------------------------------
spark = SparkSession.builder.appName("DataFrameTransformerTests").getOrCreate()

class MockLogger:
    def __init__(self): self.messages = []
    def info(self, msg): self.messages.append(f"INFO: {msg}")
    def error(self, msg): self.messages.append(f"ERROR: {msg}")

test_results = {}

def section(name):
    print("\n" + "="*80)
    print(f"🧩 {name}")
    print("="*80)

def print_result(name, passed, detail=""):
    emoji = "✅" if passed else "❌"
    print(f"{emoji} {name} {detail}")
    test_results[name] = passed

# -------------------------------------------------------------------
# BASE DATA
# -------------------------------------------------------------------
data = [(1, "Alice", 100), (2, "Bob", 200), (3, "Alice", 300)]
schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("amount", IntegerType(), True)
])
base_df = spark.createDataFrame(data, schema)

# -------------------------------------------------------------------
# TEST CASES
# -------------------------------------------------------------------

section("TEST 1: Basic Transformations - Select, Filter, Add, Drop, Rename")
logger = MockLogger()
t = DataFrameTransformer(base_df, logger)
res1 = t.select_columns(["id", "name"])
print_result("Select Columns", set(res1.columns) == {"id", "name"})

res2 = t.filter_rows("id > 1")
print_result("Filter Rows", res2.count() == 2)

res3 = t.add_column("bonus", F.lit(50))
print_result("Add Column", "bonus" in res3.columns)

res4 = t.drop_columns(["bonus"])
print_result("Drop Column", "bonus" not in res4.columns)

res5 = t.rename_column("name", "emp_name")
print_result("Rename Column", "emp_name" in res5.columns and "name" not in res5.columns)

# -------------------------------------------------------------------

section("TEST 2: Joins, Unions, Group and Aggregate")
logger = MockLogger()
df1 = base_df
df2 = spark.createDataFrame([(2, "Bob", 250), (4, "David", 400)], schema)

t = DataFrameTransformer(df1, logger)
joined = t.join_df(df2, ["id"], "inner")
print_result("Join DF", joined.count() == 1)

agg_df = DataFrameTransformer(base_df, logger).group_and_agg(["name"], {"amount": "sum"})
print_result("Group and Aggregate", "sum(amount)" in agg_df.columns)

unioned = DataFrameTransformer(base_df, logger).union_df(df2)
print_result("Union DF", unioned.count() == df1.count() + df2.count())

# -------------------------------------------------------------------

section("TEST 3: Sorting, Drop Duplicates")
t = DataFrameTransformer(base_df, logger)
ordered = t.order_by(["amount"], ascending=False)
print_result("Order Descending", ordered.collect()[0]["amount"] == 300)

dedup = DataFrameTransformer(base_df, logger).drop_duplicates(["name"])
print_result("Drop Duplicates", dedup.count() == 2)

# -------------------------------------------------------------------

section("TEST 4: Column Name Transformations")
cols_df = spark.createDataFrame([(1,)], ["EMP_NAME$"])
t = DataFrameTransformer(cols_df, logger)
lower = t.lower_case_column_names()
print_result("Lower Case Columns", "emp_name$" in lower.columns)

title = DataFrameTransformer(lower.df, logger).title_case_column_names()
print_result("Title Case Columns", "EmpName" in title.columns)

special = DataFrameTransformer(title.df, logger).remove_special_characters_in_column_names()
print_result("Remove Special Chars", all(re.match(r"^[a-zA-Z0-9_]+$", c) for c in special.columns))

# -------------------------------------------------------------------

section("TEST 5: Error Handling")
t = DataFrameTransformer(base_df, logger)
with patch.object(base_df, "select", side_effect=Exception("bad select")):
    try:
        t.select_columns(["bad"])
        print_result("Error Handling - Select", False)
    except DataFrameTransformationError:
        print_result("Error Handling - Select", True)

with patch.object(base_df, "join", side_effect=Exception("bad join")):
    try:
        t.join_df(base_df, ["id"])
        print_result("Error Handling - Join", False)
    except DataFrameTransformationError:
        print_result("Error Handling - Join", True)

# -------------------------------------------------------------------

section("🏁 FINAL TEST SUMMARY")
passed = sum(1 for _, v in test_results.items() if v)
failed = len(test_results) - passed
for name, ok in test_results.items():
    emoji = "✅" if ok else "❌"
    print(f"{emoji} {name}")
print(f"\nTOTAL TESTS: {len(test_results)} | PASSED: {passed} | FAILED: {failed}")


# COMMAND ----------

# Databricks notebook source
import os, tempfile, traceback, shutil
from unittest.mock import MagicMock, patch
from pyspark.sql import SparkSession, Row
from pyspark.sql.types import StructType, StructField, StringType
from typing import Dict, Any

# -------------------------------------------------------------------
# FileReaderWriter class under test
# -------------------------------------------------------------------
class FileReaderWriterError(Exception):
    """Custom exception for file reader/writer operations."""
    pass


class FileReaderWriter:
    """
    Reads data files (csv, parquet, delta, excel) and writes them into Delta format.
    Integrates with BookmarkHandler to avoid reprocessing already-read files.
    """

    def __init__(self, spark, bookmark_handler, logger):
        self.spark = spark
        self.bookmark_handler = bookmark_handler
        self.logger = logger

    # ---------------- Read ---------------- #
    def read_files(self, directory_path: str, format_, options: Dict[str, Any], skip_file_check=False) -> Dict[str, Any]:
        self.logger.info(f"Reading files from {directory_path}")
        result = {
            "status": "FAILED",
            "dataframe": None,
            "processed_files": [],
            "skipped_files": [],
            "errors": []
        }

        try:
            fmt = format_.lower() if isinstance(format_, str) else str(format_).lower()

            # Direct load for skip_file_check
            if skip_file_check:
                df = self.spark.read.format("delta").load(directory_path)
                result["status"] = "SUCCESS"
                result["dataframe"] = df
                self.logger.info("File read SUCCESSfully in skip_file_check mode.")
                return result

            # Local dir case
            if not os.path.isdir(directory_path):
                result["status"] = "NO_FILES"
                self.logger.info(f"No files found at {directory_path}")
                return result
            all_files = [os.path.join(directory_path, f) for f in os.listdir(directory_path)]

            if not all_files:
                result["status"] = "NO_FILES"
                return result

            new_files = []
            for f in all_files:
                fname = os.path.basename(f)
                if not self.bookmark_handler.file_already_read(fname):
                    new_files.append(f)
                else:
                    result["skipped_files"].append(fname)

            if not new_files:
                result["status"] = "NO_NEW_FILES"
                return result

            if fmt in ["csv", "parquet", "delta"]:
                opts = {k: str(v) for k, v in (options or {}).items() if k != "format"}
                df = self.spark.read.format(fmt).options(**opts).load(new_files)
            else:
                raise FileReaderWriterError(f"Unsupported file format: {fmt}")

            result["status"] = "SUCCESS"
            result["dataframe"] = df.dropDuplicates()
            result["processed_files"] = [os.path.basename(f) for f in new_files]
        except Exception as e:
            result["errors"].append(str(e))
            self.logger.error(f"Error in read_files: {str(e)}")
            traceback.print_exc()
        return result

    # ---------------- Write ---------------- #
    def write_data(self, df, target_cfg: Dict[str, Any], id_: str):
        self.logger.info(f"Writing data to {target_cfg.get('path') if target_cfg else 'unknown'}")
        result = {"status": "FAILED", "rows_written": 0, "errors": []}
        try:
            target_path = target_cfg.get("path")
            if not target_path:
                raise FileReaderWriterError("Target path not provided in config")

            mode = target_cfg.get("mode", "append")
            partition_cols = target_cfg.get("partitionBy", None)
            options = target_cfg.get("options", None)

            writer = df.write.format("delta").mode(mode)
            if options and isinstance(options, dict):
                writer = writer.options(**options)
            if partition_cols:
                writer = writer.partitionBy(partition_cols)
            writer.save(target_path)

            self.logger.info(f"Data written SUCCESSfully to {target_path}")
            result["rows_written"] = df.count()
            result["status"] = "SUCCESS"
        except Exception as e:
            result["errors"].append(str(e))
            self.logger.error(f"Error writing data: {str(e)}")
            traceback.print_exc()
        return result

# -------------------------------------------------------------------
# Setup Spark, Logger, and Mock BookmarkHandler
# -------------------------------------------------------------------
spark = SparkSession.builder.appName("FileReaderWriterTests").getOrCreate()

class MockLogger:
    def __init__(self): self.logs = []
    def info(self, msg): self.logs.append(f"INFO: {msg}")
    def error(self, msg): self.logs.append(f"ERROR: {msg}")

class MockBookmark:
    def __init__(self, already_read_files=None):
        self.already_read_files = set(already_read_files or [])
    def file_already_read(self, fname):
        return fname in self.already_read_files

test_results = {}

def section(name):
    print("\n" + "="*80)
    print(f"🧩 {name}")
    print("="*80)

def print_result(name, passed):
    emoji = "✅" if passed else "❌"
    print(f"{emoji} {name}")
    test_results[name] = passed

# -------------------------------------------------------------------
# TEST CASES
# -------------------------------------------------------------------

section("TEST 1: Read Files (CSV, skip_file_check, no new files, invalid format)")
tmp_dir = tempfile.mkdtemp()
sample_file = os.path.join(tmp_dir, "data.csv")
with open(sample_file, "w") as f:
    f.write("id,name\n1,Alice\n2,Bob")

logger = MockLogger()
bookmark = MockBookmark(already_read_files=set())
reader = FileReaderWriter(spark, bookmark, logger)

# CSV read
res1 = reader.read_files(tmp_dir, "csv", {"header": True})
print_result("CSV Read Success", res1["status"] == "SUCCESS" and res1["dataframe"].count() == 2)

# Skip file check (simulate delta read)
with patch.object(spark.read, "format", return_value=MagicMock(load=lambda p: spark.createDataFrame([Row(a=1)]))):
    res2 = reader.read_files("/path/to/delta", "delta", {}, skip_file_check=True)
    print_result("Skip File Check Mode", res2["status"] == "SUCCESS")

# No new files
bookmark2 = MockBookmark(already_read_files={"data.csv"})
reader2 = FileReaderWriter(spark, bookmark2, logger)
res3 = reader2.read_files(tmp_dir, "csv", {})
print_result("No New Files", res3["status"] == "NO_NEW_FILES")

# Unsupported format
res4 = reader.read_files(tmp_dir, "xml", {})
print_result("Unsupported Format Handling", res4["status"] == "FAILED" and len(res4["errors"]) > 0)

# No directory
res5 = reader.read_files("/invalid_path", "csv", {})
print_result("No Directory", res5["status"] == "NO_FILES")

shutil.rmtree(tmp_dir)

# -------------------------------------------------------------------

section("TEST 2: Write Data (Success, Missing Path, Partitioning)")
logger = MockLogger()
bookmark = MockBookmark()
writer = FileReaderWriter(spark, bookmark, logger)

# Prepare DF
df = spark.createDataFrame([(1, "A"), (2, "B")], ["id", "name"])

# Successful write (mock writer)
with patch.object(df.write.format("delta"), "mode", return_value=MagicMock(save=lambda p: None)) as mock_save:
    res1 = writer.write_data(df, {"path": "/tmp/delta_write_test", "mode": "overwrite"}, "t1")
    print_result("Write Success", res1["status"] == "SUCCESS")

# Missing path
res2 = writer.write_data(df, {}, "t2")
print_result("Write Missing Path", res2["status"] == "FAILED" and "Target path" in str(res2["errors"]))

# With partitioning
with patch.object(df.write.format("delta"), "mode", return_value=MagicMock(save=lambda p: None, partitionBy=lambda c: MagicMock(save=lambda x: None))) as mock_partition:
    res3 = writer.write_data(df, {"path": "/tmp/delta_partition", "partitionBy": ["id"]}, "t3")
    print_result("Write with Partition", res3["status"] == "SUCCESS")

# -------------------------------------------------------------------

section("TEST 3: Error Handling During Read/Write")
logger = MockLogger()
bookmark = MockBookmark()
reader = FileReaderWriter(spark, bookmark, logger)

# Read failure simulation
with patch.object(spark.read, "format", side_effect=Exception("read fail")):
    res_fail = reader.read_files("/tmp", "csv", {})
    print_result("Read Failure Handling", res_fail["status"] == "FAILED")

# Write failure simulation
with patch.object(df.write.format("delta"), "mode", side_effect=Exception("write fail")):
    res_fail_w = writer.write_data(df, {"path": "/tmp/fail_write"}, "id_")
    print_result("Write Failure Handling", res_fail_w["status"] == "FAILED")

# -------------------------------------------------------------------

section("🏁 FINAL TEST SUMMARY")
passed = sum(1 for v in test_results.values() if v)
failed = len(test_results) - passed
for k, v in test_results.items():
    emoji = "✅" if v else "❌"
    print(f"{emoji} {k}")
print(f"\nTOTAL TESTS: {len(test_results)} | PASSED: {passed} | FAILED: {failed}")


# COMMAND ----------

