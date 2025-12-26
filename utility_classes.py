# Databricks notebook source
# MAGIC %pip install jaydebeapi

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, DateType
from pyspark.sql.functions import col, lit
import datetime as dt
import numpy as np
from statsmodels.tsa.holtwinters import ExponentialSmoothing
from azure.identity import ClientSecretCredential
import urllib.request
import requests
import json
import os
import re
import jaydebeapi

from functools import reduce
import sys
import uuid
import time
from requests.adapters import HTTPAdapter, Retry
import yaml
import traceback
import logging
from datetime import date
from dateutil.relativedelta import relativedelta
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, List, Optional, Union, Callable
from dataclasses import dataclass, asdict
from delta.tables import DeltaTable
# PySpark imports
from pyspark import StorageLevel
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, LongType, FloatType, DoubleType,
    BooleanType, DateType, TimestampType, ArrayType, MapType
)
from pyspark.dbutils import DBUtils
import pandas as pd
from requests.exceptions import HTTPError, Timeout, RequestException
from io import StringIO
from pyspark.sql.functions import coalesce

# Optional imports that may not exist in all environments (guard usage where appropriate)
try:
    import pyspark.pandas as ps  # used for excel reading
except Exception:
    ps = None

from typing import Iterable

# COMMAND ----------

# ---------------------------
# Setup global logger
# ---------------------------
def setup_global_logger() -> logging.Logger:
    logger = logging.getLogger("Pipeline")
    if not logger.handlers:
        ch = logging.StreamHandler(sys.stdout)
        ch.setLevel(logging.INFO)
        fmt = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
        ch.setFormatter(fmt)
        logger.addHandler(ch)

    # Default level if not set externally
    if logger.level == 0:
        logger.setLevel(logging.INFO)
    return logger

# COMMAND ----------

def generate_forecast_df(spark, months=12, start_date=None):
    """
    Generate a PySpark DataFrame with forecast months starting from the first day of the next month.
    Columns: time (date), month (int), year (int)
    """
    if start_date is None:
        end_date = date.today()
    else:
        end_date = start_date
    forecast_start = (end_date.replace(day=1) + relativedelta(months=1))
    forecast_dates = [forecast_start + relativedelta(months=i) for i in range(months)]
    forecast_rows = [(d, d.month, d.year) for d in forecast_dates]
    return spark.createDataFrame(forecast_rows, ["time", "month", "year"])

# COMMAND ----------

# ---------------------------
# Custom Exceptions
# ---------------------------
class AppError(Exception):
    """Base exception for the application."""
    pass


class FileNotFoundError(AppError):
    """Raised when the YAML file is not found."""
    pass


class YamlParseError(AppError):
    """Raised when YAML parsing fails."""
    pass


class StorageAccessError(AppError):
    """Raised when access to ADLS or storage fails."""
    pass

# COMMAND ----------

# ---------------------------
# YAML Reader Class
# ---------------------------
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

        :param file_path: Path to YAML file (local or ADLS).
        :return: Dictionary with YAML content.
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

# COMMAND ----------

# ---------------------------
# SimpleLogger
# ---------------------------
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

    def exception(self, msg):
        """Logs an exception with traceback."""
        self.logger.exception(msg)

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

# COMMAND ----------

# ---------------------------
# AuditLogger
# ---------------------------
class AuditLoggerError(Exception):
    """Custom exception for Audit Logger errors."""
    pass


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

    def _table_exists(self) -> bool:
        """Check if Delta table exists at given path."""
        try:
            # Try to read; if SUCCESS -> True
            df = self.spark.read.format("delta").load(self.delta_path)
            cnt = df.count() if df is not None else 0
            self.logger.info(f"Delta table {self.delta_path} exists with {cnt} record(s).")
            return True
        except Exception:
            return False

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

    def log(self, log_dict: dict):
        """
        Append audit log entry into Delta table.
        :param log_dict: Dictionary of audit details.
        """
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

# COMMAND ----------

# ---------------------------
# BookmarkHandler
# ---------------------------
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

        if self.datatype not in ["file", "db", "api"]:
            raise BookmarkError("datatype must be one of the following 'file', 'db' & 'api")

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
        if self.datatype not in ["db", "api"]:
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

# COMMAND ----------

# ---------------------------
# DataFrameTransformer
# ---------------------------
class DataFrameTransformationError(Exception):
    """Custom exception for DataFrame transformations."""
    pass


class DataFrameTransformer:
    """
    Applies transformations on PySpark DataFrames.
    Provides both generic Spark transformations and custom ones (column renaming).
    """

    def __init__(self, df: DataFrame, logger=None):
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
    def select_columns(self, cols: List[str]) -> DataFrame:
        try:
            self.df = self.df.select(*cols)
            self._log("info", f"Selected columns: {cols}")
            return self.df
        except Exception as e:
            self._log("error", f"Error selecting columns {cols}: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def filter_rows(self, condition: str) -> DataFrame:
        try:
            self.df = self.df.filter(condition)
            self._log("info", f"Applied filter condition: {condition}")
            return self.df
        except Exception as e:
            self._log("error", f"Error filtering rows with condition {condition}: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def add_column(self, col_name: str, expr) -> DataFrame:
        try:
            self.df = self.df.withColumn(col_name, expr)
            self._log("info", f"Added column: {col_name}")
            return self.df
        except Exception as e:
            self._log("error", f"Error adding column {col_name}: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def drop_columns(self, cols: List[str]) -> DataFrame:
        try:
            self.df = self.df.drop(*cols)
            self._log("info", f"Dropped columns: {cols}")
            return self.df
        except Exception as e:
            self._log("error", f"Error dropping columns {cols}: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def rename_column(self, old_name: str, new_name: str) -> DataFrame:
        try:
            self.df = self.df.withColumnRenamed(old_name, new_name)
            self._log("info", f"Renamed column {old_name} to {new_name}")
            return self.df
        except Exception as e:
            self._log("error", f"Error renaming column {old_name}: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def join_df(self, other_df: DataFrame, on: List[str], how: str = "inner") -> DataFrame:
        try:
            self.df = self.df.join(other_df, on=on, how=how)
            self._log("info", f"Joined with another DataFrame on {on} with method {how}")
            return self.df
        except Exception as e:
            self._log("error", f"Error joining DataFrames: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def group_and_agg(self, group_cols: List[str], agg_dict: Dict[str, str]) -> DataFrame:
        try:
            # convert aggregation dict to pyspark agg expressions
            agg_exprs = {k: v for k, v in agg_dict.items()}
            self.df = self.df.groupBy(group_cols).agg(agg_exprs)
            self._log("info", f"Grouped by {group_cols} with aggregations {agg_dict}")
            return self.df
        except Exception as e:
            self._log("error", f"Error in group and aggregation: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def order_by(self, cols: List[str], ascending: bool = True) -> DataFrame:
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

    def drop_duplicates(self, subset: List[str] = None) -> DataFrame:
        try:
            self.df = self.df.dropDuplicates(subset)
            self._log("info", f"Dropped duplicates on {subset if subset else 'all columns'}")
            return self.df
        except Exception as e:
            self._log("error", f"Error dropping duplicates: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def union_df(self, other_df: DataFrame) -> DataFrame:
        try:
            self.df = self.df.unionByName(other_df)
            self._log("info", f"Unioned DataFrame with another")
            return self.df
        except Exception as e:
            self._log("error", f"Error unioning DataFrames: {str(e)}")
            raise DataFrameTransformationError(str(e))

    # ---------------- Custom Column Name Transformations ---------------- #
    def lower_case_column_names(self) -> DataFrame:
        try:
            for col in list(self.df.columns):
                self.df = self.df.withColumnRenamed(col, col.lower())
            self._log("info", "Converted all column names to lowercase")
            return self.df
        except Exception as e:
            self._log("error", f"Error converting column names to lowercase: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def title_case_column_names(self) -> DataFrame:
        try:
            for col in list(self.df.columns):
                new_name = col.title().replace("_", "")
                self.df = self.df.withColumnRenamed(col, new_name)
            self._log("info", "Converted all column names to title case")
            return self.df
        except Exception as e:
            self._log("error", f"Error converting column names to title case: {str(e)}")
            raise DataFrameTransformationError(str(e))

    def remove_special_characters_in_column_names(self) -> DataFrame:
        try:
            for col in list(self.df.columns):
                new_name = re.sub(r"[^0-9a-zA-Z_]", "", col)
                self.df = self.df.withColumnRenamed(col, new_name)
            self._log("info", "Removed special characters from column names")
            return self.df
        except Exception as e:
            self._log("error", f"Error removing special characters from column names: {str(e)}")
            raise DataFrameTransformationError(str(e))

# COMMAND ----------

class NielsonDataReader:
    """
    Reads Excel files using pandas and transforms them into Spark DataFrames.
    Supports unpivot (melt) transformation.
    """

    def __init__(self, spark: SparkSession, logger=None):
        self.spark = spark
        self.logger = logger

    def get_unpivoted_df(self, file_path: str, sheet_name=0, fixed_columns: list = None, date_column_name: str = "date_attribute", value_column_name: str = "attribute_value") -> DataFrame:
        """
        Takes a pandas DataFrame and unpivots it and returns a Spark DataFrame.

        :param pdf: Input pandas DataFrame
        :param fixed_columns: Columns to keep as-is (not unpivoted)
        :param date_column_name: Name for unpivoted column name
        :param value_column_name: Name for unpivoted values
        :return: Spark DataFrame
        """
        try:
            df = self.read_excel(file_path, sheet_name=sheet_name)
            self._log("Starting unpivot transformation")

            # Normalize numeric FIXED columns
            numeric_fixed_cols = ["MAT_2YA", "MAT_YA", "MAT_TY", "YTD", "TOTALS"]
            df = self._normalize_fixed_numeric_columns(df, numeric_fixed_cols)

            unpivoted_pdf = self.unpivot(df, fixed_columns, date_column_name, value_column_name)
            self._log("Converting pandas DataFrame to Spark DataFrame")
            return unpivoted_pdf
        except Exception as e:
            self._error(f"Error during unpivot: {e}")
            raise

    # --------------------------------------------------------- #
    #                      READ EXCEL                           #
    # --------------------------------------------------------- #
    def read_excel(self, file_path: str, sheet_name=0) -> pd.DataFrame:
        """
        Reads Excel file using pandas.

        :param file_path: Path to Excel file
        :param sheet_name: Sheet name or index (default first sheet)
        :return: pandas DataFrame
        """
        try:            
            self._log(f"Reading Excel file: {file_path}")
            pdf = pd.read_excel(file_path, sheet_name=sheet_name)
            return pdf
        except Exception as e:
            self._error(f"Error reading Excel file: {e}")
            raise

    # --------------------------------------------------------- #
    #                      UNPIVOT DATA                         #
    # --------------------------------------------------------- #
    def unpivot(
        self,
        pdf: pd.DataFrame,
        fixed_columns: List[str],
        date_column_name: str = "date_attribute",
        value_column_name: str = "attribute_value"
    ) -> DataFrame:
        """
        Unpivots pandas DataFrame and returns Spark DataFrame.

        :param pdf: Input pandas DataFrame
        :param fixed_columns: Columns to keep as-is (not unpivoted)
        :param date_column_name: Name for unpivoted column name
        :param value_column_name: Name for unpivoted values
        :return: Spark DataFrame
        """
        try:
            self._log("Starting unpivot transformation")

            # Validate columns
            missing_cols = set(fixed_columns) - set(pdf.columns)
            if missing_cols:
                raise ValueError(f"Missing columns in input data: {missing_cols}")

            # Identify columns to unpivot
            value_vars = [c for c in pdf.columns if c not in fixed_columns]

            if not value_vars:
                raise ValueError("No columns available for unpivoting")

            # Pandas melt
            unpivoted_pdf = pd.melt(
                pdf,
                id_vars=fixed_columns,
                value_vars=value_vars,
                var_name=date_column_name,
                value_name=value_column_name
            )

            self._log("Converting pandas DataFrame to Spark DataFrame")
            spark_df = self.spark.createDataFrame(unpivoted_pdf)

            return spark_df

        except Exception as e:
            self._error(f"Error during unpivot: {e}")
            raise
    
    def _normalize_fixed_numeric_columns(
            self,
            pdf: pd.DataFrame,
            numeric_columns: List[str]
        ) -> pd.DataFrame:
        """
        Forces numeric fixed columns to float (double-safe)
        Handles int, float, null safely
        """
        for col in numeric_columns:
            if col in pdf.columns:
                pdf[col] = pd.to_numeric(pdf[col], errors="coerce")
        return pdf

    # --------------------------------------------------------- #
    #                       LOGGING                             #
    # --------------------------------------------------------- #
    def _log(self, message: str):
        if self.logger:
            self.logger.info(message)
        else:
            print(f"[INFO] {message}")

    def _error(self, message: str):
        if self.logger:
            self.logger.error(message)
        else:
            print(f"[ERROR] {message}")


# COMMAND ----------

# ---------------------------
# FileReaderWriter
# ---------------------------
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
        """
        Reads files from given directory (only new files not in bookmark).
        :param directory_path: Directory containing source files
        :param options: Dictionary with read options {format, header, inferSchema, etc.}
        :return: Dict containing dataframe, processed_files, skipped_files, errors
        """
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
                self.logger.info(f"File read SUCCESSfully in skip_file_check mode is {skip_file_check}.")
                return result

            # Build list of files (supports ADLS mounted and local directories)
            all_files = []
            if directory_path.startswith("abfss://") or directory_path.startswith("/mnt/"):
                fs = self.spark._jvm.org.apache.hadoop.fs.FileSystem.get(self.spark._jsc.hadoopConfiguration())
                statuses = fs.listStatus(self.spark._jvm.org.apache.hadoop.fs.Path(directory_path))
                all_files = [str(p.getPath()) for p in statuses]
            else:
                if not os.path.isdir(directory_path):
                    result["status"] = "NO_FILES"
                    self.logger.info(f"No files found at {directory_path}")
                    return result
                all_files = [os.path.join(directory_path, f) for f in os.listdir(directory_path)]

            if not all_files:
                result["status"] = "NO_FILES"
                self.logger.info(f"No files found at {directory_path}")
                return result

            new_files = []
            for f in all_files:
                file_name = os.path.basename(str(f))
                if not self.bookmark_handler.file_already_read(file_name):
                    new_files.append(f)
                else:
                    result["skipped_files"].append(file_name)

            if not new_files:
                result["status"] = "NO_NEW_FILES"
                self.logger.info(f"No new files found at {directory_path}")
                return result

            # Read files
            df = None
            if fmt in ["csv", "parquet", "delta"]:
                # Convert options values to strings where appropriate
                opts = {k: str(v) for k, v in (options or {}).items() if k != "format"}
                df = self.spark.read.format(fmt).options(**opts).load(new_files)
                self.logger.info("Files read SUCCESSfully.")

            elif fmt in ["excel", "xlsx", "xlx"]:
                if ps is None:
                    raise FileReaderWriterError("pyspark.pandas (ps) not available for excel reading.")

                if options.get("is_promo", False):
                    processor = PromoCalendarReader(self.spark, self.logger)
                    df = processor.read_excel(new_files[0])
                    for i in range(1, len(new_files)):
                        pdf = processor.read_excel(new_files[i])
                        df = df.unionByName(pdf, allowMissingColumns=True)
                else:
                    if options.get("is_nielson", False):
                        processor = NielsonDataReader(self.spark, self.logger)
                        df = processor.get_unpivoted_df(file_path=(new_files[0]), sheet_name=options.get("sheet_name", 0), fixed_columns=options.get("fixed_columns", []), date_column_name=options.get("date_column_name", "attribute"), value_column_name=options.get("value_column_name", "value"))
                        for i in range(1, len(new_files)):
                            pdf = processor.get_unpivoted_df(file_path=(new_files[i]), sheet_name=options.get("sheet_name", 0), fixed_columns=options.get("fixed_columns", []), date_column_name=options.get("date_column_name", "attribute"), value_column_name=options.get("value_column_name", "value"))
                            df = df.unionByName(pdf, allowMissingColumns=True)
                    else:
                        if ps is None:
                            raise FileReaderWriterError("pyspark.pandas (ps) not available for excel reading.")
                        # Read first file then union subsequent ones, allow missing columns
                        df = ps.read_excel(new_files[0], **{k: v for k, v in (options or {}).items() if k != "format"}).to_spark()
                        for i in range(1, len(new_files)):
                            pdf = ps.read_excel(new_files[i], **{k: v for k, v in (options or {}).items() if k != "format"}).to_spark()
                            df = df.unionByName(pdf, allowMissingColumns=True)
                self.logger.info("Excel files read SUCCESSfully.")
            else:
                raise FileReaderWriterError(f"Unsupported file format: {fmt}")

            result["status"] = "SUCCESS"
            result["dataframe"] = df.dropDuplicates()
            result["processed_files"] = [os.path.basename(str(f)) for f in new_files]

        except Exception as e:
            result["errors"].append(str(e))
            self.logger.error(f"Error in read_files: {str(e)}")
            traceback.print_exc()

        return result

    # ---------------- Write ---------------- #
    def write_data(self, df: DataFrame, target_cfg: Dict[str, Any], id_: str, is_snapshot: bool):
        """
        Writes Spark dataframe into Delta format as per target config.
        :param df: Spark dataframe to write
        :param target_cfg: Dict with target details {path, mode, partitionBy(optional)}
        :return: Dict with status, rows_written, errors
        """
        self.logger.info(f"Writing data to {target_cfg.get('path')}")
        result = {"status": "FAILED", "rows_written": 0, "errors": []}
        try:
            target_path = target_cfg.get("path")
            if not target_path:
                raise FileReaderWriterError("Target path not provided in config")

            mode = target_cfg.get("mode", "append")
            partition_cols = target_cfg.get("partitionBy", None)
            options = target_cfg.get("options", None)
            
            if is_snapshot:
                snapshot_column = target_cfg.get("snapshot_column", None)
                if snapshot_column is None:
                    raise ValueError("Snapshot column not provided in config")
                write_daily_snapshots(df, snapshot_column, target_path, self.logger)
            else:
                writer = df.write.format("delta").mode(mode)
                if options and isinstance(options, dict):
                    writer = writer.options(**options)

                if partition_cols:
                    # partition_cols can be list or string
                    writer = writer.partitionBy(partition_cols)

                writer.save(target_path)
                self.logger.info(f"Data written SUCCESSfully to {target_path}")

            row_count = df.count() if df is not None else 0
            result["rows_written"] = row_count
            result["status"] = "SUCCESS"

        except Exception as e:
            result["errors"].append(str(e))
            self.logger.error(f"Error writing data: {str(e)}")
            traceback.print_exc()

        return result

# COMMAND ----------

class OracleError(Exception):
    """Custom exception for Oracle operations."""
    pass


class OracleClient:
    """
    Oracle client for fetching, inserting, updating, and deleting data 
    using PySpark JDBC. 
    """

    def __init__(self, spark: SparkSession, jdbc_url: str, properties: Dict[str, Any], logger=None):
        self.spark = spark
        self.jdbc_url = jdbc_url
        self.properties = properties or {}
        self.logger = logger

    # --------------------------------------------------------- #
    #                          FETCH                            #
    # --------------------------------------------------------- #
    def fetch(
        self,
        table: Optional[str] = None,
        query: Optional[str] = None,
        partition_column: Optional[str] = None,
        lower_bound: Optional[int] = None,
        upper_bound: Optional[int] = None,
        num_partitions: Optional[int] = None
    ) -> Dict[str, Any]:

        result = {"status": "FAILED", "dataframe": None, "error": None}

        try:
            if not table and not query:
                raise OracleError("Either 'table' or 'query' must be provided.")

            if partition_column and lower_bound is not None and upper_bound is not None and num_partitions:
                self._log(f"Partitioned read: {partition_column} [{lower_bound}–{upper_bound}], partitions={num_partitions}")

                df = self.spark.read.jdbc(
                    url=self.jdbc_url,
                    table=table if table else f"({query}) tmp",
                    column=partition_column,
                    lowerBound=int(lower_bound),
                    upperBound=int(upper_bound),
                    numPartitions=int(num_partitions),
                    properties=self.properties
                )
            else:
                self._log("Non-partitioned read")
                df = self.spark.read.jdbc(
                    url=self.jdbc_url,
                    table=table if table else f"({query}) tmp",
                    properties=self.properties
                )

            result["status"] = "SUCCESS"
            result["dataframe"] = df.dropDuplicates()

        except (AnalysisException, OracleError) as e:
            result["error"] = str(e)
            self._error(str(e))

        except Exception as e:
            msg = f"Error fetching from Oracle: {str(e)}\n{traceback.format_exc()}"
            result["error"] = msg
            self._error(msg)

        return result

    # --------------------------------------------------------- #
    #                          INSERT                           #
    # --------------------------------------------------------- #
    def insert(self, df: DataFrame, table: str, mode: str = "append") -> Dict[str, Any]:
        result = {"status": "FAILED", "rows_written": 0, "error": None}
        try:
            if df is None or not isinstance(df, DataFrame):
                raise OracleError("Invalid DataFrame.")
            if not table:
                raise OracleError("Target table name is required.")

            self._log(f"Inserting into {table} (mode={mode})")
            df.write.jdbc(self.jdbc_url, table=table, mode=mode, properties=self.properties)

            result["status"] = "SUCCESS"
            result["rows_written"] = df.count()

        except (OracleError) as e:
            result["error"] = str(e)
            self._error(str(e))

        except Exception as e:
            msg = f"Error inserting into Oracle: {str(e)}\n{traceback.format_exc()}"
            result["error"] = msg
            self._error(msg)

        return result

    # --------------------------------------------------------- #
    #                UPDATE USING MERGE (UPSERT)                #
    # --------------------------------------------------------- #
    def update(self, df: DataFrame, target_table: str, key_columns: List[str]) -> Dict[str, Any]:
        result = {"status": "FAILED", "merge_sql": None, "error": None}

        try:
            if df is None:
                raise OracleError("DataFrame required.")
            if not target_table:
                raise OracleError("Target table required.")
            if not key_columns:
                raise OracleError("Key columns required.")

            staging = f"{target_table}_STAGING"
            self._log(f"Writing merge staging table: {staging}")

            df.write.jdbc(self.jdbc_url, table=staging, mode="overwrite", properties=self.properties)

            merge_cond = " AND ".join([f"t.{c} = s.{c}" for c in key_columns])
            update_set = ", ".join([f"t.{c} = s.{c}" for c in df.columns if c not in key_columns])

            merge_sql = f"""
                MERGE INTO {target_table} t
                USING {staging} s
                ON ({merge_cond})
                WHEN MATCHED THEN UPDATE SET {update_set}
                WHEN NOT MATCHED THEN INSERT ({", ".join(df.columns)})
                VALUES ({", ".join(["s."+c for c in df.columns])})
            """

            result["status"] = "SUCCESS"
            result["merge_sql"] = merge_sql.strip()
            self._log("Generated MERGE SQL.")

        except Exception as e:
            msg = f"Error during update merge: {str(e)}\n{traceback.format_exc()}"
            result["error"] = msg
            self._error(msg)

        return result

    # --------------------------------------------------------- #
    #                  UPDATE-ONLY (NO INSERT)                 #
    # --------------------------------------------------------- #
    def update_records(self, df: DataFrame, target_table: str, key_columns: List[str]) -> Dict[str, Any]:
        result = {"status": "FAILED", "update_sql": None, "error": None}

        try:
            if df is None:
                raise OracleError("DataFrame required.")
            if not key_columns:
                raise OracleError("Key columns required.")

            staging = f"{target_table}_UPD_STAGING"
            self._log(f"Writing update staging: {staging}")

            df.write.jdbc(self.jdbc_url, table=staging, mode="overwrite", properties=self.properties)

            set_clause = ", ".join([f"t.{c} = s.{c}" for c in df.columns if c not in key_columns])
            join_cond = " AND ".join([f"t.{c} = s.{c}" for c in key_columns])

            update_sql = f"""
                UPDATE {target_table} t
                SET {set_clause}
                WHERE EXISTS (
                    SELECT 1 FROM {staging} s
                    WHERE {join_cond}
                )
            """

            result["status"] = "SUCCESS"
            result["update_sql"] = update_sql.strip()
            self._log("Generated UPDATE-only SQL.")

        except Exception as e:
            msg = f"Error generating UPDATE SQL: {str(e)}\n{traceback.format_exc()}"
            result["error"] = msg
            self._error(msg)

        return result

    # --------------------------------------------------------- #
    #                          DELETE                           #
    # --------------------------------------------------------- #
    def delete_records(
        self,
        target_table: str,
        df: Optional[DataFrame] = None,
        key_columns: Optional[List[str]] = None,
        where_condition: Optional[str] = None
    ) -> Dict[str, Any]:

        result = {"status": "FAILED", "delete_sql": None, "error": None}

        try:
            if not target_table:
                raise OracleError("Target table required.")

            # --------- DELETE USING WHERE CONDITION -------- #
            if where_condition:
                delete_sql = f"DELETE FROM {target_table} WHERE {where_condition}"
                result["status"] = "SUCCESS"
                result["delete_sql"] = delete_sql.strip()
                self._log("Generated DELETE SQL using WHERE condition.")
                return result

            # --------- DELETE USING DATAFRAME PK VALUES -------- #
            if df is None or not key_columns:
                raise OracleError("To delete using DataFrame, both df and key_columns are required.")

            staging = f"{target_table}_DEL_STAGING"
            self._log(f"Writing delete staging table: {staging}")

            df.select(key_columns).dropDuplicates().write.jdbc(
                self.jdbc_url, table=staging, mode="overwrite", properties=self.properties
            )

            join_cond = " AND ".join([f"t.{c} = s.{c}" for c in key_columns])

            delete_sql = f"""
                DELETE FROM {target_table} t
                WHERE EXISTS (
                    SELECT 1 FROM {staging} s
                    WHERE {join_cond}
                )
            """

            result["status"] = "SUCCESS"
            result["delete_sql"] = delete_sql.strip()
            self._log("Generated DELETE SQL using DataFrame keys.")

        except Exception as e:
            msg = f"Error during delete: {str(e)}\n{traceback.format_exc()}"
            result["error"] = msg
            self._error(msg)

        return result

    # --------------------------------------------------------- #
    #                       LOGGING HELPERS                    #
    # --------------------------------------------------------- #
    def _log(self, message: str):
        if self.logger:
            try:
                self.logger.info(message)
            except Exception:
                pass
        else:
            print(f"[INFO] {message}")

    def _error(self, message: str):
        if self.logger:
            try:
                self.logger.error(message)
            except Exception:
                pass
        else:
            print(f"[ERROR] {message}")

# COMMAND ----------

class AzureSQLError(Exception):
    """Custom exception for Azure SQL operations."""
    pass


class AzureSQLClient:
    """
    Azure SQL client for fetching, inserting, updating, and merging data
    using PySpark and JDBC with Azure AD token-based authentication.

    ✅ Works on Spark Connect and classic clusters
    ✅ Executes DML (UPDATE / MERGE / DELETE / CREATE)
    ✅ No MSAL4J or ODBC dependency
    """

    def __init__(self, spark, server: str, database: str,
                 tenant_id: str, client_id: str, client_secret: str, logger):
        self.spark = spark
        self.server = server
        self.database = database
        self.tenant_id = tenant_id
        self.client_id = client_id
        self.client_secret = client_secret
        self.logger = logger

        # JDBC driver details
        self.driver_class = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
        self.jdbc_jar = "/tmp/mssql-jdbc.jar"
        self._ensure_driver()

    # ------------------------------------------------------------------
    def _ensure_driver(self):
        """Download the Microsoft JDBC driver if it isn't already present."""
        if not os.path.exists(self.jdbc_jar):
            url = (
                "https://repo1.maven.org/maven2/com/microsoft/sqlserver/"
                "mssql-jdbc/12.4.2.jre11/mssql-jdbc-12.4.2.jre11.jar"
            )
            self.logger.info("Downloading Microsoft JDBC driver...")
            urllib.request.urlretrieve(url, self.jdbc_jar)
            self.logger.info("✅ JDBC driver ready at /tmp/mssql-jdbc.jar")

    # ------------------------------------------------------------------
    def _get_token(self) -> str:
        """Fetch an Azure AD access token for Azure SQL."""
        self.logger.info("Requesting Azure AD access token via azure-identity...")
        credential = ClientSecretCredential(
            tenant_id=self.tenant_id,
            client_id=self.client_id,
            client_secret=self.client_secret,
        )
        token = credential.get_token("https://database.windows.net/.default").token
        return token

    # ------------------------------------------------------------------
    def execute_sql(self, sql: str) -> Dict[str, Any]:
        """Execute DML or DDL SQL using token-based authentication."""
        result = {"status": "FAILED", "sql": sql, "error": None}
        try:
            #self.logger.info(f"Executing SQL via JDBC (token auth): {sql}")

            token = self._get_token()
            jdbc_url = (
                f"jdbc:sqlserver://{self.server};database={self.database};"
                f"encrypt=true;trustServerCertificate=false;"
                f"hostNameInCertificate=*.database.windows.net;"
            )

            conn = jaydebeapi.connect(
                self.driver_class,
                jdbc_url,
                {"accessToken": token},
                self.jdbc_jar
            )

            curs = conn.cursor()
            curs.execute(sql)
            conn.commit()
            curs.close()
            conn.close()

            result["status"] = "SUCCESS"
        except Exception as e:
            result["error"] = str(e)
            self.logger.error(f"❌ Error executing SQL via JDBC: {e}")
        return result

    # ------------------------------------------------------------------
    def fetch(self, table: Optional[str] = None, query: Optional[str] = None) -> Dict[str, Any]:
        """Read a table or query into a Spark DataFrame."""
        result = {"status": "FAILED", "dataframe": None, "error": None}
        try:
            token = self._get_token()
            jdbc_url = (
                f"jdbc:sqlserver://{self.server};database={self.database};"
                f"encrypt=true;trustServerCertificate=false;"
                f"hostNameInCertificate=*.database.windows.net;"
            )
            properties = {"accessToken": token, "driver": self.driver_class}

            if table:
                self.logger.info(f"Fetching from table: {table}")
                df = self.spark.read.jdbc(url=jdbc_url, table=table, properties=properties)
            elif query:
                self.logger.info("Fetching using query")
                df = self.spark.read.jdbc(url=jdbc_url, table=f"({query}) tmp", properties=properties)
            else:
                raise AzureSQLError("Either table or query must be provided.")

            result["status"] = "SUCCESS"
            result["dataframe"] = df.dropDuplicates() if df is not None else None
        except AnalysisException as ae:
            result["error"] = f"Spark Analysis error: {ae}"
            self.logger.error(result["error"])
        except Exception as e:
            result["error"] = f"Error fetching from Azure SQL: {e}"
            self.logger.error(result["error"])
        return result

    def insert(self, df: DataFrame, table: str, mode: str = "append") -> Dict[str, Any]:
        """Insert DataFrame into Azure SQL via JDBC (optimized, token-safe)."""

        result = {"status": "FAILED", "rows_written": 0, "error": None}

        try:
            # --------------------------------------------------
            # 1. Refresh token immediately before write
            # --------------------------------------------------
            token = self._get_token()
            jdbc_url = (
                    f"jdbc:sqlserver://{self.server};database={self.database};"
                    f"encrypt=true;trustServerCertificate=false;"
                    f"hostNameInCertificate=*.database.windows.net;"
                )
            properties = {"accessToken": token, "driver": self.driver_class}

            self.logger.info(f"Inserting into {table}, mode={mode}")
            df.write.jdbc(url=jdbc_url, table=table, mode=mode, properties=properties)

            # --------------------------------------------------
            # 5. Post-write metrics (safe action)
            # --------------------------------------------------
            result["rows_written"] = df.count()
            result["status"] = "SUCCESS"

        except Exception as e:
            result["error"] = f"Error inserting into Azure SQL: {e}"
            self.logger.error(result["error"])

        return result


    # ------------------------------------------------------------------
    def update_columns(self, table: str, set_dict: Dict[str, Any], where: Optional[str] = None) -> Dict[str, Any]:
        """Run a simple UPDATE statement."""
        set_clause = ", ".join([f"{col} = {repr(val)}" for col, val in set_dict.items()])
        update_sql = f"UPDATE {table} SET {set_clause}"
        if where:
            update_sql += f" WHERE {where}"
        return self.execute_sql(update_sql)

    # ------------------------------------------------------------------
    def merge(self, df: DataFrame, target_table: str, key_columns: List[str]) -> Dict[str, Any]:
        """Perform MERGE (upsert) between DataFrame and target table."""
        result = {"status": "FAILED", "merge_sql": None, "error": None}
        try:
            if not key_columns:
                raise AzureSQLError("Key columns required for MERGE.")

            if "." in target_table:
                schema, table = target_table.replace("[", "").replace("]", "").split(".")
            else:
                schema, table = "dbo", target_table

            staging_table = f"[{schema}].[{table}_STAGING]"
            self.logger.info(f"Writing to staging table {staging_table}...")

            token = self._get_token()
            jdbc_url = (
                f"jdbc:sqlserver://{self.server};database={self.database};"
                f"encrypt=true;trustServerCertificate=false;"
                f"hostNameInCertificate=*.database.windows.net;"
            )
            props = {"accessToken": token, "driver": self.driver_class}
            df.write.jdbc(url=jdbc_url, table=staging_table, mode="overwrite", properties=props)

            merge_conditions = " AND ".join([f"t.{col}=s.{col}" for col in key_columns])
            set_updates = ", ".join([f"t.{col}=s.{col}" for col in df.columns if col not in key_columns])

            merge_sql = f"""
                MERGE [{schema}].[{table}] AS t
                USING {staging_table} AS s
                ON ({merge_conditions})
                WHEN MATCHED THEN UPDATE SET {set_updates}
                WHEN NOT MATCHED THEN INSERT ({", ".join(df.columns)})
                VALUES ({", ".join([f"s.{col}" for col in df.columns])});
            """

            result = self.execute_sql(merge_sql)
            result["merge_sql"] = merge_sql.strip()
        except Exception as e:
            result["error"] = str(e)
            self.logger.error(f"Error merging {target_table}: {e}")
        return result

    # ------------------------------------------------------------------
    def update_from_dataframe(self, df: DataFrame, table: str,
                              key_columns: List[str], update_dict: Dict[str, Any]) -> Dict[str, Any]:
        """
        Update existing rows in Azure SQL table where primary key columns in DataFrame match target table rows.
        Example:
            update_dict = {"is_current": False, "effective_end_date": current_date}
        """
        result = {"status": "FAILED", "update_sql": None, "error": None}
        try:
            if not key_columns:
                raise AzureSQLError("Primary key columns must be provided.")
            if df is None or df.count() == 0:
                raise AzureSQLError("DataFrame is empty, nothing to update.")

            # Write the DataFrame to a temporary staging table
            schema, base_table = "dbo", table.replace("[", "").replace("]", "").split(".")[-1]
            staging_table = f"[{schema}].[{base_table}_UPDATE_STAGING]"

            self.logger.info(f"Writing staging table {staging_table} for updates...")
            token = self._get_token()
            jdbc_url = (
                f"jdbc:sqlserver://{self.server};database={self.database};"
                f"encrypt=true;trustServerCertificate=false;"
                f"hostNameInCertificate=*.database.windows.net;"
            )
            props = {"accessToken": token, "driver": self.driver_class}
            df.write.jdbc(url=jdbc_url, table=staging_table, mode="overwrite", properties=props)

            # Build UPDATE SQL using JOIN pattern
            set_clause = ", ".join([
                f"t.{col} = {repr(val) if not isinstance(val, bool) else int(val)}"
                for col, val in update_dict.items()
            ])
            join_condition = " AND ".join([f"t.{col} = s.{col}" for col in key_columns])

            update_sql = f"""
                UPDATE t
                SET {set_clause}
                FROM {table} AS t
                INNER JOIN {staging_table} AS s
                ON {join_condition};
            """

            result = self.execute_sql(update_sql)
            result["update_sql"] = update_sql.strip()
        except Exception as e:
            result["error"] = str(e)
            self.logger.error(f"Error updating from DataFrame for {table}: {e}")
        return result
    
    # ------------------------------------------------------------------
    def update_all_from_dataframe(self, df: DataFrame, table: str, key_columns: List[str]) -> Dict[str, Any]:
        """
        Update existing rows in Azure SQL table using values from the provided DataFrame.
        All columns (except primary keys) will be updated where primary key columns match.
        """

        result = {"status": "FAILED", "update_sql": None, "error": None}
        try:
            if not key_columns:
                raise AzureSQLError("Primary key columns must be provided.")
            if df is None or df.count() == 0:
                raise AzureSQLError("DataFrame is empty, nothing to update.")

            # Extract schema and table name
            schema, base_table = "dbo", table.replace("[", "").replace("]", "").split(".")[-1]
            staging_table = f"[{schema}].[{base_table}_UPDATE_STAGING]"

            self.logger.info(f"Writing staging table {staging_table} for updates...")

            # Write DataFrame to temporary staging table
            token = self._get_token()
            jdbc_url = (
                f"jdbc:sqlserver://{self.server};database={self.database};"
                f"encrypt=true;trustServerCertificate=false;"
                f"hostNameInCertificate=*.database.windows.net;"
            )
            props = {"accessToken": token, "driver": self.driver_class}
            df.write.jdbc(url=jdbc_url, table=staging_table, mode="overwrite", properties=props)

            # Build SQL SET clause dynamically (update all non-key columns)
            all_columns = df.columns
            update_columns = [col for col in all_columns if col not in key_columns]

            if not update_columns:
                raise AzureSQLError("No non-key columns available to update.")

            set_clause = ", ".join([f"t.[{col}] = s.[{col}]" for col in update_columns])
            join_condition = " AND ".join([f"t.[{col}] = s.[{col}]" for col in key_columns])

            update_sql = f"""
                UPDATE t
                SET {set_clause}
                FROM {table} AS t
                INNER JOIN {staging_table} AS s
                ON {join_condition};
            """

            self.logger.info(f"Executing dynamic update on {table}...")
            result = self.execute_sql(update_sql)
            result["update_sql"] = update_sql.strip()
            result["status"] = "SUCCESS"

        except Exception as e:
            result["error"] = str(e)
            self.logger.error(f"Error updating from DataFrame for {table}: {e}")

        return result

# COMMAND ----------

# ---------------------------
# PipelineProcessor
# ---------------------------
class PipelineProcessor:
    """
    Generic pipeline processor for Databricks:
    - Reads input using IO client
    - Applies PySpark transformations (SQL + API)
    - Enforces schema, handles missing/extra cols
    - Runs DQ checks
    - Writes output as Delta
    """

    def __init__(self, spark: SparkSession, config: dict, io_client, logger, end_date, max_date):
        self.spark = spark
        self.config = config or {}
        self.io_client = io_client
        self.logger = logger
        self.end_date = end_date
        self.max_date = max_date
        self.errors = []
        self.warnings = []

    def _get_schema(self):
        """Convert YAML schema dict to Spark StructType"""
        dtype_map = {
            "string": StringType(),
            "int": IntegerType(),
            "integer": IntegerType(),
            "long": LongType(),
            "float": FloatType(),
            "double": DoubleType(),
            "boolean": BooleanType(),
            "date": DateType(),
            "timestamp": TimestampType()
        }
        fields = []
        for col, dtype in (self.config.get("schema") or {}).items():
            dtype_obj = dtype_map.get(str(dtype).lower(), StringType())
            fields.append(StructField(col, dtype_obj, True))
        return StructType(fields)

    def read_input(self):
        """Read input data using IO client"""
        try:
            input_cfg = self.config.get("input", {})
            path = input_cfg.get("path")
            incremental_col = self.config.get("incremental_column")

            if not path:
                self.logger.error("Input path not provided in config.")
                return None

            self.logger.info(f"Reading Input from path: {path}")
            read_result = self.io_client.read_files(path, "delta", {}, True)
            if read_result.get("status") == "SUCCESS":
                df = read_result.get("dataframe")
                if df is None:
                    return None

                # Apply incremental filters if incremental column exists
                if incremental_col:
                    if self.max_date is not None:
                        df = df.filter((F.to_timestamp(F.col(incremental_col)) > F.lit(self.max_date)) &
                                       (F.to_timestamp(F.col(incremental_col)) <= F.lit(self.end_date)))
                    else:
                        df = df.filter(F.to_timestamp(F.col(incremental_col)) <= F.lit(self.end_date))
                return df.dropDuplicates()
            else:
                self.logger.error(f"Reading input failed for path: {path}, status={read_result.get('status')}")
                return None
        except Exception as e:
            self.errors.append({"read_error": str(e)})
            raise

    def apply_transformations(self, df: DataFrame) -> DataFrame:
        self.logger.info("Applying PySpark + SQL transformations from config")
        for t in self.config.get("transformations", []) or []:
            try:
                if isinstance(t, str) and t.strip().lower().startswith("sql:"):
                    query = t.split("sql:", 1)[1].strip()
                    df.createOrReplaceTempView("df")
                    df = self.spark.sql(query)
                else:
                    # Execute transformation code with Spark functions in a safe local environment
                    local_env = {"df": df, "F": F, "trim_cols": trim_cols, "Window": Window }
                    exec(t, {}, local_env)
                    df = local_env["df"]
            except Exception as e:
                self.logger.error(f"Transformation failed: {str(e)}")
                self.errors.append({"transformation_error": f"{t}: {str(e)}"})
        self.logger.info("Applied PySpark + SQL transformations from config")
        return df

    def enforce_schema(self, df: DataFrame) -> DataFrame:
        """Enforce schema: drop extra, add missing, cast types"""
        schema = self._get_schema()
        required_cols = [f.name for f in schema.fields]
        df_cols = df.columns

        # Drop extra
        extra = [c for c in df_cols if c not in required_cols]
        if extra:
            self.logger.warning(f"extra_columns_dropped : {extra}")
            self.warnings.append({"extra_columns_dropped": extra})
            df = df.drop(*extra)

        # Add missing
        missing = [c for c in required_cols if c not in df_cols]
        if missing:
            self.logger.error(f"missing_columns : {missing}")
            self.errors.append({"missing_columns": missing})
            for col in missing:
                dtype = schema[col].dataType
                df = df.withColumn(col, F.lit(None).cast(dtype))

        # Cast to expected dtypes
        for field in schema.fields:
            try:
                df = df.withColumn(field.name, F.col(field.name).cast(field.dataType))
            except Exception:
                self.errors.append({"cast_error": f"Failed to cast {field.name} to {field.dataType.simpleString()}"})
        self.logger.info("Schema enforced")
        return df.select(required_cols)

    def run_quality_checks(self, df: DataFrame) -> DataFrame:
        dq = self.config.get("dq_checks", {}) or {}
        self.logger.info("Running Quality Check on data")
        # Not Null
        for col in dq.get("not_null", []) or []:
            bad = df.filter(F.col(col).isNull()).count()
            if bad > 0:
                self.logger.error(f"not_null_failed_{col} : {bad}")
                self.errors.append({f"not_null_failed_{col}": bad})

        # Unique
        for col in dq.get("unique", []) or []:
            dup = df.groupBy(col).count().filter(F.col("count") > 1).count()
            if dup > 0:
                self.logger.error(f"unique_failed_{col} : {dup}")
                self.errors.append({f"unique_failed_{col}": dup})

        # Regex
        for col, pattern in (dq.get("regex", {}) or {}).items():
            bad = df.filter(~F.col(col).rlike(pattern)).count()
            if bad > 0:
                self.logger.error(f"regex_failed_{col} : {bad}")
                self.errors.append({f"regex_failed_{col}": bad})

        # Ranges
        for col, bounds in (dq.get("ranges", {}) or {}).items():
            try:
                low, high = bounds
                bad = df.filter((F.col(col) < F.lit(low)) | (F.col(col) > F.lit(high))).count()
                if bad > 0:
                    self.logger.error(f"range_failed_{col} : {bad}")
                    self.errors.append({f"range_failed_{col}": bad})
            except Exception as e:
                self.logger.error(f"Invalid range spec for {col}: {bounds} - {e}")
                self.errors.append({"range_spec_error": f"{col}: {bounds}"})

        # Custom SQL checks
        for sql_query in (dq.get("custom_sql", []) or []):
            try:
                df.createOrReplaceTempView("df")
                bad = self.spark.sql(sql_query).count()
                if bad > 0:
                    self.logger.error(f"custom_sql_failed : {sql_query}")
                    self.errors.append({"custom_sql_failed": sql_query})
            except Exception as e:
                self.logger.error(f"custom_sql_error : {sql_query} /n Error: {str(e)}")
                self.errors.append({"custom_sql_error": f"{sql_query}: {str(e)}"})

        self.logger.info("Quality Check on data completed")
        return df

    def write_output(self, df: DataFrame):
        output_cfg = self.config.get("output", {}) or {}
        try:
            self.logger.info("Writing output data")
            writer = df.write.format("delta").mode(output_cfg.get("mode", "append")).option("mergeSchema", "true")

            partition_by = output_cfg.get("partition_by")
            if partition_by:
                writer = writer.partitionBy(partition_by)

            # Save data to path
            writer.save(output_cfg["path"])
            self.logger.info("Writing output data completed")
        except Exception as e:
            self.errors.append({"write_error": str(e)})
            raise

    def run(self):
        try:
            df = self.read_input()
            df_count = df.count() if df is not None else 0
            self.logger.info(f"df_count : {df_count}")
            if df_count > 0:
                if self.config.get("schema_enforcement", True):
                    df = self.enforce_schema(df)
                df = self.apply_transformations(df)
                df = self.run_quality_checks(df)
                self.write_output(df)

            return {
                "status": "SUCCESS" if not self.errors else "completed_with_errors",
                "row_count": df_count,
                "errors": self.errors if df_count > 0 else ["No new data found"],
                "warnings": self.warnings
            }
        except Exception as e:
            return {
                "status": "failed",
                "row_count": 0,
                "errors": str(e),
                "traceback": traceback.format_exc()
            }

# COMMAND ----------

def unpivot_location_sales(df):
    try:
        cols = df.columns

        kg_cols = [c for c in cols if c.endswith("_KG")]
        ctr_cols = [c for c in cols if c.endswith("_CTR") or c.endswith("_CRT")]

        if not kg_cols:
            raise ValueError("No columns ending with '_KG' found.")
        if not ctr_cols:
            raise ValueError("No columns ending with '_CTR' or '_CRT' found.")

        exprs = []

        for kg in kg_cols:
            loc = kg.replace("_KG", "")

            ctr = None
            if f"{loc}_CTR" in ctr_cols:
                ctr = f"{loc}_CTR"
            elif f"{loc}_CRT" in ctr_cols:
                ctr = f"{loc}_CRT"

            # 🚀 Key Fix: Add dummy non-null field to prevent NULL struct optimization
            if ctr:
                exprs.append(
                    F.struct(
                        F.lit(loc).alias("Location"),
                        F.col(kg).alias("SalesWgt"),
                        F.col(ctr).alias("SalesQtyCarton"),
                        F.lit(1).alias("_keep")       # <--- IMPORTANT
                    )
                )
            else:
                exprs.append(
                    F.struct(
                        F.lit(loc).alias("Location"),
                        F.col(kg).alias("SalesWgt"),
                        F.lit(None).alias("SalesQtyCarton"),
                        F.lit(1).alias("_keep")       # <--- IMPORTANT
                    )
                )

        df2 = df.withColumn("sales_struct", F.array(*exprs))
        df2 = df2.withColumn("exploded", F.explode_outer("sales_struct"))

        df3 = df2.select(
            *df.columns,
            F.col("exploded.Location"),
            F.col("exploded.SalesWgt"),
            F.col("exploded.SalesQtyCarton")
        )

        df_final = df3.drop(*kg_cols, *ctr_cols, "sales_struct", "exploded")

        return df_final

    except Exception as e:
        raise RuntimeError(f"Error in unpivot_location_sales: {str(e)}")

# COMMAND ----------

# ---------------------------
# GoldReader
# ---------------------------
class GoldReader:
    def __init__(self, config: dict, spark: SparkSession, logger, raw_layer_path, engineered_layer_path, models_layer_path, folder=None):
        self.config = config or {}
        self.spark = spark
        self.logger = logger
        self.raw_layer_path = raw_layer_path
        self.engineered_layer_path = engineered_layer_path
        self.models_layer_path = models_layer_path
        self.folder = folder
        self.df_dict = {}

    def read_sources(self, start_date=None, end_date=None) -> None:
        """
        Reads delta sources mentioned in config and applies incremental filters if applicable.
        """
        try:
            sources = self.config.get("sources", {}) or {}
            incremental_col = self.config.get("incremental_column")

            for alias, path in sources.items():

                if alias == 'snapshot_data' and self.folder:
                    path = path[:-1] if path.endswith("/") else path
                    path = f"{path}/{self.folder}"
                
                if path.lower().startswith("bronze:"):
                    new_path = f"{self.raw_layer_path}"
                elif path.lower().startswith("silver:"):
                    new_path = f"{self.engineered_layer_path}"
                elif path.lower().startswith("gold:"):
                    new_path = f"{self.models_layer_path}"
                else:
                    self.logger.error(f"Invalid source path: {path}")
                    raise Exception(f"Invalid source path: {path}")

                path = f"{new_path}/{path.split(":", 1)[1].strip()}"
                self.logger.info(f"Reading source: {alias} from {path}")
                df = self.spark.read.format("delta").load(path)

                if incremental_col not in df.columns:
                    incremental_col = None

                # Apply incremental filter logic if incremental_column exists
                if incremental_col and alias == 'main':
                    if start_date is not None and end_date is not None:
                        self.logger.info(f"Filtering {alias} between {start_date} and {end_date}")
                        df = df.filter((F.col(incremental_col) > F.lit(start_date)) &
                                       (F.col(incremental_col) <= F.lit(end_date)))
                    elif start_date is not None:
                        self.logger.info(f"Filtering {alias} from {start_date}")
                        df = df.filter(F.col(incremental_col) > F.lit(start_date))
                    elif end_date is not None:
                        self.logger.info(f"Filtering {alias} before {end_date}")
                        df = df.filter(F.col(incremental_col) <= F.lit(end_date))

                self.df_dict[alias] = df.dropDuplicates()

        except Exception as e:
            self.logger.error(f"Error while reading sources: {str(e)}")
            self.logger.error(traceback.format_exc())
            raise

    def apply_transformations(self) -> None:
        """
        Apply transformations defined in config.
        """
        try:
            transformations = (self.config.get("transformation", {}) or {}).get("steps", []) or []
            if not transformations:
                self.logger.warning("No transformations defined in config")
                return

            for step in transformations:
                self.logger.info(f"Applying transformation step : {step}.")
                try:
                    from pyspark.sql import types as T
                    from datetime import datetime
                    from dateutil.relativedelta import relativedelta
                    import datetime as dt

                    # Provide F and df_dict to step execution, and avoid exposing globals
                    exec(step, {"F": F, "Window": Window, "pd": pd, "generate_forecast_df": generate_forecast_df, "spark": spark, "reduce": reduce,"T": T, "datetime": datetime, "relativedelta": relativedelta, "dt": dt, "unpivot_location_sales": unpivot_location_sales, "unpivot_df":unpivot_df, "pivot_df":pivot_df}, {"df": self.df_dict})
                except Exception as step_err:
                    self.logger.error(f"Error applying step: {step}")
                    self.logger.error(str(step_err))
                    raise

        except Exception as e:
            self.logger.error(f"Error in transformations: {str(e)}")
            self.logger.error(traceback.format_exc())
            raise

    def create_hash_column(self) -> None:
        """
        Create a hash column as per config (hash_column_details).
        """
        try:
            hash_details = self.config.get("hash_column_details")
            if not hash_details:
                self.logger.info("No hash column details provided in config")
                return

            final_df_name = (self.config.get("transformation", {}) or {}).get("final_result_dataframe")
            if not final_df_name or final_df_name not in self.df_dict:
                raise ValueError("Final dataframe not found before creating hash column")

            df = self.df_dict[final_df_name]
            hash_col_name = hash_details.get("name", "hash_value")
            cols = hash_details.get("columns", [])

            if not cols:
                raise ValueError("No columns specified for hash calculation")

            self.logger.info(f"Creating hash column '{hash_col_name}' using columns: {cols}")
            df = df.withColumn(
                hash_col_name,
                F.md5(F.concat_ws("||", *[F.col(c).cast("string") for c in cols]))
            )
            self.df_dict[final_df_name] = df

        except Exception as e:
            self.logger.error(f"Error while creating hash column: {str(e)}")
            self.logger.error(traceback.format_exc())
            raise

    def scd_type_2_columns(self) -> None:
        """
        Add SCD Type 2 standard columns if applicable.
        """
        try:
            if not self.config.get("scd_2_applicable", False):
                self.logger.info("SCD Type 2 not applicable. Skipping.")
                return

            final_df_name = (self.config.get("transformation", {}) or {}).get("final_result_dataframe")
            if not final_df_name or final_df_name not in self.df_dict:
                raise ValueError("Final dataframe not found before adding SCD Type 2 columns")

            df = self.df_dict[final_df_name]
            self.logger.info("Adding SCD Type 2 columns")

            df = (df.withColumn("EffectiveStartDate", F.current_date())
                    .withColumn("EffectiveEndDate", F.lit(None).cast("date"))
                    .withColumn("IsCurrent", F.lit(True)))

            self.df_dict[final_df_name] = df

        except Exception as e:
            self.logger.error(f"Error while adding SCD Type 2 columns: {str(e)}")
            self.logger.error(traceback.format_exc())
            raise

    def get_final_dataframe(self) -> DataFrame:
        """
        Get the final result dataframe as defined in config
        """
        try:
            final_df_name = (self.config.get("transformation", {}) or {}).get("final_result_dataframe")
            if not final_df_name:
                raise ValueError("Final result dataframe name not found in config")

            final_df = self.df_dict.get(final_df_name)
            if final_df is None:
                raise ValueError(f"Final dataframe '{final_df_name}' not created in transformations")

            self.logger.info(f"Returning final dataframe: {final_df_name}")
            final_df = final_df.dropDuplicates()
            return final_df

        except Exception as e:
            self.logger.error(f"Error getting final dataframe: {str(e)}")
            self.logger.error(traceback.format_exc())
            return None

# COMMAND ----------

# ---------------------------
# DeltaTableComparator
# ---------------------------
class DeltaTableComparator:
    def __init__(self, spark: SparkSession, logger, scd_2_applicable=True, id_column='_id', is_upsert = True):
        self.spark = spark
        self.logger = logger
        self.scd_2_applicable = scd_2_applicable
        self.id_column = id_column
        self.is_upsert = is_upsert

    def compare_and_prepare(self, df1: DataFrame, df2_path: str, primary_keys: list, hash_column: str):
        """
        Compare df1 with existing Delta table at df2_path and return:
            df_insert -> new records
            df_update -> changed records (based on hash_column)

        Returns:
            (df_insert, df_update, max_row_id)
        """
        try:
            table_exists = False
            try:
                df2 = self.spark.read.format("delta").load(df2_path)
                if self.scd_2_applicable:
                    df2 = df2.filter(F.col("IsCurrent") == F.lit(True))
                # If load succeeded, table exists
                df2_count = df2.count()
                table_exists = True
                self.logger.info(f"✅ Table found at {df2_path}")
            except AnalysisException:
                table_exists = False
                self.logger.warning(f"⚠️ Table not found at {df2_path}, treating as first load")

            if not table_exists:
                df_insert = df1.dropDuplicates() if df1 is not None else None
                df_update = df_insert.limit(0) if df_insert is not None else None
                return df_insert, df_update, 0

            # Ensure row_id exists on target
            if self.id_column not in df2.columns:
                raise Exception(f"Target table must have a {self.id_column} column")

            max_row_id_row = df2.agg(F.max(self.id_column).alias("max_row_id")).collect()
            max_row_id = int(max_row_id_row[0]["max_row_id"]) if max_row_id_row and max_row_id_row[0]["max_row_id"] is not None else 0
            self.logger.info(f"ℹ️ Max row_id in df2: {max_row_id}")

            if not self.is_upsert:
                df_insert = df1
                df_update = df_insert.limit(0)
                max_row_id = 0
                return df_insert, df_update, max_row_id

            # New records: left_anti join on primary keys
            df_insert = df1.join(df2, on=primary_keys, how="left_anti").dropDuplicates()

            df_joined = (
                    df1.alias("a")
                    .join(df2.alias("b"), on=primary_keys, how="inner")
                )
            if self.scd_2_applicable:
                df_joined = df_joined.filter(F.col(f"a.{hash_column}") != F.col(f"b.{hash_column}"))

            df_update = df_joined.select(*[F.col(f"a.{c}").alias(c) for c in df1.columns]).dropDuplicates()
            return df_insert, df_update, max_row_id

        except Exception as e:
            self.logger.error(f"Error in compare_and_prepare: {str(e)}")
            traceback.print_exc()
            return None, None, 0

# COMMAND ----------

class GoldDeltaWriter:
    def __init__(self, spark: SparkSession, logger):
        self.spark = spark
        self.logger = logger
        self.revert_back = 0

    def _align_schema_with_delta(self, df: DataFrame, delta_table_path: str) -> DataFrame:
        """Align schema and types with existing Delta table before write."""
        try:
            existing_df = self.spark.read.format("delta").load(delta_table_path)
            existing_schema = {f.name: f.dataType for f in existing_df.schema.fields}
            for col in df.columns:
                if col in existing_schema:
                    target_type = existing_schema[col]
                    source_type = dict((f.name, f.dataType) for f in df.schema.fields).get(col)
                    if source_type is not None and str(target_type) != str(source_type):
                        self.logger.info(f"Casting column {col} from {source_type} to {target_type}")
                        df = df.withColumn(col, F.col(col).cast(target_type))
            return df
        except Exception:
            self.logger.info("No existing Delta schema found for alignment or alignment failed (continuing).")
            return df

    def _has_data(self, df: DataFrame) -> bool:
        """Safely check if DataFrame has records (works in Databricks Connect)."""
        try:
            return df is not None and isinstance(df, DataFrame) and df.limit(1).count() > 0
        except Exception:
            return False

    def write_to_gold(self, df_insert: DataFrame, df_update: DataFrame, delta_table_path: str, primary_keys: list, scd_2_applicable: str,
        write_mode: str = "append"):
        """
        Writes inserts and SCD Type-2 updates to the Delta table.
        Compatible with Databricks Connect / Spark Connect.
        """
        try:
            today = datetime.today().date().isoformat()
            self.logger.info(f"today = {today}")

            # Cache once
            df_insert = df_insert.persist()
            df_update = df_update.persist()

            # ✅ Safe validation
            has_insert = self._has_data(df_insert)
            has_update = self._has_data(df_update)

            if not has_insert and not has_update:
                return {"status": "SUCCESS", "message": "df_insert and df_update are empty, no records inserted", "records_insert_count": 0, "records_update_count": 0}

            records_to_insert_count = df_insert.count()
            records_to_update_count = df_update.count()

            if has_update:
                try:
                    delta_table = DeltaTable.forPath(self.spark, delta_table_path)
                except Exception:
                    delta_table = None
                    self.logger.warning(f"Delta table {delta_table_path} does not exist yet for update flow.")

                if delta_table is not None:
                    merge_condition = " AND ".join([f"t.{pk} = s.{pk}" for pk in primary_keys])

                    if scd_2_applicable:
                        self.logger.info("Marking old records as IsCurrent=false and setting EffectiveEndDate")
                        try:
                            (
                                delta_table.alias("t")
                                .merge(df_update.alias("s"), merge_condition)
                                .whenMatchedUpdate(
                                    condition="t.IsCurrent = true",
                                    set={
                                        "EffectiveEndDate": F.lit(today),
                                        "IsCurrent": F.lit(False)
                                    }
                                )
                                .execute()
                            )
                            self.revert_back += 1
                            self.logger.info("Old records are updated as IsCurrent=false and setting EffectiveEndDate")
                        except Exception as me:
                            self.logger.error(f"Merge update step failed: {me}")
                            traceback.print_exc()
                            raise
                    else:
                        self.logger.info("Performing simple UPSERT: updating matched records and inserting new ones")
                        try:
                            (
                                delta_table.alias("t")
                                .merge(df_update.alias("s"), merge_condition)
                                # When matched, update all columns except primary keys
                                .whenMatchedUpdate(
                                    set={col: F.col(f"s.{col}") for col in df_update.columns if col not in primary_keys}
                                )
                                .execute()
                            )
                            self.logger.info("Upsert operation completed successfully.")
                            self.revert_back += 1
                        except Exception as me:
                            self.logger.error(f"Merge update step failed: {me}")
                            traceback.print_exc()
                            raise

            if has_insert:                        
                # Append new data
                try:
                    df_insert = self._align_schema_with_delta(df_insert, delta_table_path)
                    df_insert.write.format("delta").mode(write_mode).option("mergeSchema", "true").save(delta_table_path)
                    self.revert_back += 1
                except Exception as e:
                    self.logger.error(f"Failed to append records to Delta: {e}")
                    traceback.print_exc()
                    self.rollback_gold_changes(delta_table_path)
                    return {"status": "failed", "message": f"Failed to append to Delta: {str(e)}", "records_insert_count": 0, "records_update_count": 0}
            else:
                return {"status": "SUCCESS", "message": f"No new data to Ingest", "records_insert_count": 0, "records_update_count": 0}

            return {
                "status": "SUCCESS",
                "message": f"Upsert done on Delta table at path {delta_table_path}",
                "records_insert_count": records_to_insert_count if has_insert else 0,
                "records_update_count": records_to_update_count if has_update else 0
            }

        except Exception as e:
            self.logger.error(f"Error in write_to_gold: {str(e)}")
            traceback.print_exc()
            return {"status": "failed", "message": f"Error encountered: {str(e)}", "records_insert_count": 0, "records_update_count": 0}

    def rollback_gold_changes(self, delta_table_path: str):
        """Rolls back the Delta table to previous version."""
        try:
            if not DeltaTable.isDeltaTable(self.spark, delta_table_path):
                self.logger.warning(f"No Delta table found at path: {delta_table_path}")
                return {"status": "failed", "message": f"No Delta table found at {delta_table_path}", "records_insert_count": 0, "records_update_count": 0}

            delta_table = DeltaTable.forPath(self.spark, delta_table_path)
            history_df = delta_table.history()
            history = history_df.select("version", "timestamp").orderBy(F.desc("version")).collect()

            if self.revert_back == 1:
                if len(history) < 2:
                    self.logger.warning("Only one version found. No previous version to rollback.")
                    return {"status": "failed", "message": "No previous version available for rollback."}
                previous_version = history[1]["version"]
            elif self.revert_back == 2:
                if len(history) < 3:
                    self.logger.warning("Only two versions found. No previous version to rollback.")
                    return {"status": "failed", "message": "No previous version available for rollback."}
                previous_version = history[2]["version"]
            else:
                self.logger.warning("No rollback required.")
                return {"status": "failed", "message": "No rollback required."}

            self.logger.info(f"Rolling back Delta table at {delta_table_path} to version {previous_version}")

            old_df = self.spark.read.format("delta").option("versionAsOf", previous_version).load(delta_table_path)
            old_df.write.format("delta").mode("overwrite").save(delta_table_path)

            self.logger.info(f"SUCCESSfully rolled back to version {previous_version}")
            return {"status": "SUCCESS", "message": f"Rolled back to version {previous_version}"}
        except Exception as e:
            self.logger.error(f"Rollback failed: {str(e)}")
            traceback.print_exc()
            return {"status": "failed", "message": f"Rollback failed: {str(e)}"}

# COMMAND ----------

class GoldSQLWriter:
    """
    Azure SQL equivalent of GoldDeltaWriter.
    Performs SCD Type 2 logic with automatic backup and rollback safety
    using AzureSQLClient.
    Uses a single reusable backup table per dimension.
    """

    def __init__(self, spark: SparkSession, logger, sql_client):
        """
        :param spark: SparkSession
        :param logger: Logger instance
        :param sql_client: Instance of AzureSQLClient
        """
        self.spark = spark
        self.logger = logger
        self.sql_client = sql_client
        self.backup_table_name = None

    # ------------------------------------------------------------------
    def _rollback_transaction(self, table_name: str):
        """Backward-compatible rollback hook."""
        return self._restore_backup(table_name)
        
    def _has_data(self, df: DataFrame) -> bool:
        """Safely check if DataFrame has records."""
        try:
            return df is not None and isinstance(df, DataFrame) and df.limit(1).count() > 0
        except Exception:
            return False
        
    def _if_table_exists(self, table_name: str) -> Dict[str, Any]:
        
        try:
            check_sql = f"SELECT TOP 1 * FROM {table_name};"
            if self.sql_client.execute_sql(check_sql)["status"] == 'SUCCESS':
                return True
            else:
                return False
        except Exception as e:
            self.logger.error(f"❌ Error creating new Table {table_name}: {e}")
            return False

    # ------------------------------------------------------------------
    def _create_backup(self, table_name: str) -> Dict[str, Any]:
        """
        Create or replace a reusable backup copy of the target table before any write.
        Always overwrites the same backup table instead of creating timestamped versions.
        """
        try:
            self.backup_table_name = f"{table_name}_BACKUP"

            # Drop the backup table if it already exists
            drop_sql = f"DROP TABLE IF EXISTS {self.backup_table_name};"
            self.logger.info(f"🧹 Dropping existing backup table if any: {self.backup_table_name}")
            self.sql_client.execute_sql(drop_sql)

            # Create a fresh copy
            backup_sql = f"SELECT * INTO {self.backup_table_name} FROM {table_name};"
            self.logger.info(f"📦 Creating backup table: {self.backup_table_name}")
            result = self.sql_client.execute_sql(backup_sql)

            if result["status"] == "SUCCESS":
                self.logger.info(f"✅ Backup created successfully: {self.backup_table_name}")
            else:
                self.logger.error(f"❌ Backup creation failed: {result['error']}")

            return result
        except Exception as e:
            self.logger.error(f"❌ Error creating backup for {table_name}: {e}")
            return {"status": "FAILED", "error": str(e)}

    # ------------------------------------------------------------------
    def _restore_backup(self, table_name: str) -> Dict[str, Any]:
        """Restore table data from the reusable backup."""
        try:
            if not self.backup_table_name:
                msg = "No backup table found. Rollback not possible."
                self.logger.warning(msg)
                return {"status": "FAILED", "message": msg}

            self.logger.warning(f"⚠️ Restoring {table_name} from {self.backup_table_name}...")

            restore_sql = f"""
                BEGIN TRANSACTION;
                    DELETE FROM {table_name};
                    INSERT INTO {table_name} SELECT * FROM {self.backup_table_name};
                COMMIT TRANSACTION;
            """
            result = self.sql_client.execute_sql(restore_sql)

            if result["status"] == "SUCCESS":
                self.logger.info(f"✅ Rollback completed successfully for {table_name}")
            else:
                self.logger.error(f"❌ Rollback failed: {result['error']}")

            return result
        except Exception as e:
            self.logger.error(f"❌ Error during rollback: {e}")
            return {"status": "FAILED", "error": str(e)}
        
    def write_to_gold(
        self,
        df_insert: DataFrame,
        df_update: DataFrame,
        table_name: str,
        primary_keys: List[str],
        scd_2_applicable: bool,
        write_mode: str = "append"
    ) -> Dict[str, Any]:
        """
        Performs insert and SCD Type 2 update on Azure SQL table
        with automatic backup and rollback (no explicit transaction statements).
        """
        try:
            today = datetime.today().date().isoformat()
            self.logger.info(f"🟢 Starting Azure SQL write for {table_name}")
            self.logger.info(f"📅 Today = {today}")

            # Cache once
            df_insert = df_insert.persist()
            df_update = df_update.persist()

            has_insert = self._has_data(df_insert)
            has_update = self._has_data(df_update)

            if not has_insert and not has_update:
                msg = "df_insert and df_update are empty. Nothing to process."
                self.logger.info(msg)
                return {
                    "status": "SUCCESS",
                    "message": msg,
                    "records_insert_count": 0,
                    "records_update_count": 0,
                }

            if self._if_table_exists(table_name):
                self.logger.info(f"Table {table_name} exists. Processing data ingestion.")
            else:
                self.logger.info(f"Creating new Table {table_name}. Processing data ingestion.")
                check_result = self.sql_client.insert(df=df_insert.limit(0), table=table_name, mode="append")

                if check_result["status"] != "SUCCESS":
                    raise Exception(f"New table {table_name} creation failed.")

                self.logger.info(
                    f"✅ Created new Table {table_name}"
                )

            # Step 1️⃣ - Create or replace backup
            backup_result = self._create_backup(table_name)
            if backup_result["status"] != "SUCCESS":
                raise Exception(f"Backup creation failed: {backup_result['error']}")

            if write_mode == 'overwrite':
                self.logger.info(f"To overwrite the data, Truncating Table {table_name}.")
                over_write_result = self.sql_client.execute_sql(f"Truncate Table {table_name}")
                if over_write_result["status"] == "SUCCESS":
                    self.logger.info(f"✅ Truncation completed successfully for {table_name}")
                else:
                    self.logger.error(f"❌ Truncation failed: {over_write_result['error']}")
            
            # Step 2️⃣ - Perform SCD Type 2 update
            if has_update:

                if scd_2_applicable:
                    self.logger.info("🟡 Performing SCD Type 2 update...")
                    update_dict = {"IsCurrent": False, "EffectiveEndDate": today}

                    update_result = self.sql_client.update_from_dataframe(df=df_update, table=table_name, key_columns=primary_keys, update_dict=update_dict)  
                else:
                    self.logger.info("🟡 Performing updates...")
                    update_result = self.sql_client.update_all_from_dataframe(df=df_update, table=table_name, key_columns=primary_keys)
                

                if update_result["status"] != "SUCCESS":
                    raise Exception(f"Update failed: {update_result['error']}")

                self.logger.info(
                    f"✅ Updated existing records (IsCurrent=False, EffectiveEndDate={today})"
                )

            # Step 3️⃣ - Perform inserts
            if has_insert:
                self.logger.info("🟢 Inserting new records into Azure SQL...")
                insert_result = self.sql_client.insert(df=df_insert, table=table_name, mode="append")

                if insert_result["status"] != "SUCCESS":
                    raise Exception(f"Insert failed: {insert_result['error']}")

                self.logger.info(
                    f"✅ Inserted {insert_result['rows_written']} new records into {table_name}"
                )

            self.logger.info(f"🎯 Operation completed successfully for {table_name}")
            return {
                "status": "SUCCESS",
                "message": f"Upsert successful for {table_name}",
                "records_insert_count": df_insert.count() if has_insert else 0,
                "records_update_count": df_update.count() if has_update else 0
            }

        except Exception as e:
            self.logger.error(f"❌ Error during Azure SQL write: {e}")
            traceback.print_exc()

            # Attempt rollback using backup
            rollback_result = self._restore_backup(table_name)
            rollback_msg = rollback_result.get("message", rollback_result.get("error", "Rollback attempted."))

            return {
                "status": "FAILED",
                "message": f"Transaction failed: {str(e)} | Rollback: {rollback_msg}",
                "records_insert_count": 0,
                "records_update_count": 0,
            }

    # ------------------------------------------------------------------
    def cleanup_backup(self) -> Dict[str, Any]:
        """Optional: Drop the backup table manually if needed."""
        try:
            if not self.backup_table_name:
                return {"status": "SKIPPED", "message": "No backup to clean up."}

            self.logger.info(f"🧹 Dropping backup table: {self.backup_table_name}")
            drop_sql = f"DROP TABLE IF EXISTS {self.backup_table_name};"
            result = self.sql_client.execute_sql(drop_sql)

            if result["status"] == "SUCCESS":
                self.logger.info("✅ Backup table dropped successfully.")
                return {"status": "SUCCESS", "message": "Backup dropped."}
            else:
                self.logger.warning(f"⚠️ Failed to drop backup table: {result['error']}")
                return {"status": "FAILED", "message": result["error"]}
        except Exception as e:
            self.logger.error(f"❌ Error cleaning up backup: {e}")
            return {"status": "FAILED", "message": str(e)}

# COMMAND ----------

class APILoader:
    """
    A unified PySpark-based class to load and process data from multiple APIs:
    - open-meteo (Weather data)
    - econdb (CPI data + forecast)
    """

    def __init__(self, spark: SparkSession, logger=None):
        self.spark = spark
        self.logger = logger
        if not self.spark:
            raise ValueError("SparkSession is required to initialize APILoader.")
        if self.logger:
            self.logger.info("APILoader initialized successfully.")

    def log(self, level: str, message: str):
        """Helper for logging."""
        if self.logger:
            getattr(self.logger, level.lower(), self.logger.info)(message)
        else:
            print(f"[{level.upper()}] {message}")

    def load_api_data(self, api_type: str, **kwargs):
        """
        Main method to fetch and process data.
        Args:
            api_type (str): 'weather' or 'cpi'
            kwargs: parameters like latitude, longitude, start_date, etc.
        Returns:
            PySpark DataFrame
        """
        try:
            if api_type.lower() == "weather":
                return self._load_weather_data(**kwargs)
            elif api_type.lower() == "cpi":
                return self._load_cpi_data(**kwargs)
            else:
                raise ValueError(f"Unsupported api_type: {api_type}. Use 'weather' or 'cpi'.")
        except Exception as e:
            self.log("error", f"Error loading API '{api_type}': {str(e)}")
            raise

    # ---------------------------------------------------------------------
    # WEATHER DATA: open-meteo.com API
    # ---------------------------------------------------------------------
    def _load_weather_data(self, latitude=24.7136, longitude=46.6753,
                           start_date="2022-01-01", timezone="Asia/Riyadh"):
        """
        Fetches daily weather metrics for a given latitude/longitude.
        """
        end_date = dt.date.today().strftime("%Y-%m-%d")
        url = (
            f"https://archive-api.open-meteo.com/v1/archive?"
            f"latitude={latitude}&longitude={longitude}&start_date={start_date}&end_date={end_date}"
            f"&daily=temperature_2m_max,temperature_2m_min,precipitation_sum,windspeed_10m_max,temperature_2m_mean"
            f"&timezone={timezone}"
        )

        self.log("info", f"Fetching weather data from: {url}")

        try:
            response = requests.get(url, timeout=30)
            response.raise_for_status()
            data = response.json()
            daily = data.get('daily', {})
            if not daily or 'time' not in daily:
                raise ValueError("API returned no 'daily' time series.")
        except requests.exceptions.RequestException as e:
            self.log("error", f"Weather API request failed: {e}")
            raise
        except Exception as e:
            self.log("error", f"Unexpected error processing weather data: {e}")
            raise

        # Convert to Pandas first
        df = pd.DataFrame(daily)
        df['time'] = pd.to_datetime(df['time'])
        df['latitude'] = latitude
        df['longitude'] = longitude
        self.log("info", f"Fetched {len(df)} weather records successfully.")

        # Convert to PySpark
        schema = StructType([
            StructField("time", DateType(), True),
            StructField("temperature_2m_max", DoubleType(), True),
            StructField("temperature_2m_min", DoubleType(), True),
            StructField("precipitation_sum", DoubleType(), True),
            StructField("windspeed_10m_max", DoubleType(), True),
            StructField("temperature_2m_mean", DoubleType(), True),
            StructField("latitude", DoubleType(), True),
            StructField("longitude", DoubleType(), True)
        ])
        spark_df = self.spark.createDataFrame(df, schema=schema)
        return spark_df

    # ---------------------------------------------------------------------
    # CPI DATA: econdb.com API with forecasting
    # ---------------------------------------------------------------------
    def _load_cpi_data(self, api_token):
        """
        Loads CPI data from Econdb and generates 12-month moving average and ETS forecasts.
        """
        url = f'https://www.econdb.com/api/series/CPISA/?token={api_token}&format=csv'
        self.log("info", f"Fetching CPI data from: {url}")

        try:
            df_cpi = pd.read_csv(url, parse_dates=['Date'])
        except Exception as e:
            self.log("error", f"Failed to fetch CPI data: {e}")
            raise

        df_cpi = df_cpi.sort_values("Date").reset_index(drop=True)
        if "CPISA" not in df_cpi.columns:
            raise ValueError("Expected 'CPISA' column missing in CPI dataset.")

        # --- Forecasts ---
        last_date = df_cpi["Date"].iloc[-1]
        last_values = df_cpi["CPISA"].iloc[-3:].tolist()

        # Moving Average
        future_ma_rows = []
        for i in range(1, 13):
            next_date = last_date + pd.DateOffset(months=i)
            next_value = np.mean(last_values[-3:])
            future_ma_rows.append({"Date": next_date, "CPI_MA3": next_value})
            last_values.append(next_value)
        future_ma_df = pd.DataFrame(future_ma_rows)

        # ETS (Holt-Winters)
        df_ets = df_cpi.set_index("Date")
        model = ExponentialSmoothing(
            df_ets["CPISA"],
            trend="add",
            seasonal="add",
            seasonal_periods=12
        ).fit()

        forecast_ets = model.forecast(12)
        future_ets_df = forecast_ets.reset_index()
        future_ets_df.columns = ["Date", "CPI_ETS"]

        # Merge historical + forecasts
        historical_df = df_cpi[["Date", "CPISA"]].copy()
        historical_df["CPI_MA3"] = historical_df["CPISA"]
        historical_df["CPI_ETS"] = historical_df["CPISA"]
        historical_df = historical_df.drop(columns=["CPISA"])

        final_df = pd.concat(
            [historical_df, pd.merge(future_ma_df, future_ets_df, on="Date", how="outer")],
            ignore_index=True
        ).sort_values("Date")

        final_df["CPI_MA3"] = final_df["CPI_MA3"].round(2)
        final_df["CPI_ETS"] = final_df["CPI_ETS"].round(2)

        self.log("info", f"CPI data fetched and forecasted. Total records: {len(final_df)}")

        # Convert to PySpark
        schema = StructType([
            StructField("Date", DateType(), True),
            StructField("CPI_MA3", DoubleType(), True),
            StructField("CPI_ETS", DoubleType(), True)
        ])
        spark_df = self.spark.createDataFrame(final_df, schema=schema)
        return spark_df

# COMMAND ----------

class UniversalAPIClient:
    """
    A fully generic API client for PySpark that supports:
    - GET / POST requests
    - JSON, CSV, or text responses
    - Authenticated or anonymous APIs
    - Batch handling for lat/long or parameter lists
    - Pagination and retry logic
    - Converts responses into PySpark DataFrames
    - Returns a structured result dictionary
    """

    def __init__(self, spark: SparkSession, logger=None, max_retries: int = 3, backoff_factor: float = 2.0):
        self.spark = spark
        self.logger = logger
        self.max_retries = max_retries
        self.backoff_factor = backoff_factor

    # -------------------------------------------------------------------
    # Logging helper
    # -------------------------------------------------------------------
    def _log(self, message: str, level: str = "INFO"):
        msg = f"[{level}] {message}"
        if self.logger:
            getattr(self.logger, level.lower(), self.logger.info)(msg)
        else:
            print(msg)

    # -------------------------------------------------------------------
    # Authentication helper
    # -------------------------------------------------------------------
    def _get_auth(self, auth: Optional[Union[str, tuple]], headers: Dict[str, str], params: Dict[str, Any]):
        """Prepares authentication headers or query parameters."""
        if isinstance(auth, str):
            if auth.lower().startswith("bearer "):
                headers["Authorization"] = auth
                return None
            elif " " not in auth:  # simple API key
                params["token"] = auth
                return None
            else:
                headers["Authorization"] = f"Bearer {auth}"
                return None
        elif isinstance(auth, tuple):
            return auth
        return None

    # -------------------------------------------------------------------
    # API Request with retries and adaptive headers
    # -------------------------------------------------------------------
    def _make_request(
        self,
        url: str,
        method: str,
        headers: Dict[str, str],
        params: Dict[str, Any],
        body: Dict[str, Any],
        auth: Optional[Union[str, tuple]],
        timeout: int,
    ) -> requests.Response:
        """Executes HTTP requests with retries and error handling."""
        for attempt in range(self.max_retries):
            try:
                if method.upper() == "GET":
                    resp = requests.get(url, headers=headers, params=params, auth=auth, timeout=timeout)
                elif method.upper() == "POST":
                    resp = requests.post(url, headers=headers, json=body, params=params, auth=auth, timeout=timeout)
                else:
                    raise ValueError("Unsupported HTTP method. Use GET or POST.")

                # Handle transient issues
                if resp.status_code in [429, 500, 502, 503, 504]:
                    self._log(f"Server busy (status {resp.status_code}), retrying...", "WARN")
                    time.sleep((attempt + 1) * self.backoff_factor)
                    continue

                if resp.status_code == 406:
                    self._log("406 Not Acceptable — retrying with text/csv", "WARN")
                    headers["Accept"] = "text/csv"
                    resp = requests.get(url, headers=headers, params=params, auth=auth, timeout=timeout)

                resp.raise_for_status()
                return resp

            except Timeout:
                self._log(f"Timeout on attempt {attempt + 1}/{self.max_retries}", "WARN")
                time.sleep((attempt + 1) * self.backoff_factor)
            except (HTTPError, RequestException) as e:
                raise e

        raise TimeoutError(f"Max retries exceeded for API request to {url}")

    # -------------------------------------------------------------------
    # Parse API Response into Pandas DataFrame
    # -------------------------------------------------------------------
    def _parse_response(self, resp: requests.Response, fmt: Optional[str]) -> pd.DataFrame:
        """Parses the API response dynamically based on content type."""
        try:
            if not fmt:
                # Auto-detect response format
                content_type = resp.headers.get("Content-Type", "").lower()
                if "json" in content_type:
                    fmt = "json"
                elif "csv" in content_type:
                    fmt = "csv"
                else:
                    fmt = "text"

            if fmt == "json":
                data = resp.json()
                if isinstance(data, dict):
                    daily = data.get('daily', None)

                    if daily:
                        df = pd.DataFrame(daily)
                        df['time'] = pd.to_datetime(df['time'])
                    else:
                        if "data" in data and isinstance(data["data"], list):
                            df = pd.json_normalize(data["data"])
                        elif any(isinstance(v, list) for v in data.values()):
                            key = next(k for k, v in data.items() if isinstance(v, list))
                            df = pd.json_normalize(data[key])
                        else:
                            df = pd.json_normalize(data)
                elif isinstance(data, list):
                    df = pd.json_normalize(data)
                else:
                    df = pd.DataFrame([data])
            elif fmt == "csv":
                df = pd.read_csv(StringIO(resp.text))
            else:
                df = pd.DataFrame({"raw_response": [resp.text]})
            return df

        except Exception as e:
            raise ValueError(f"Failed to parse API response: {e}")

    # -------------------------------------------------------------------
    # Main public method: call_api()
    # -------------------------------------------------------------------
    def call_api(
        self,
        config: Dict[str, Any],
        method: str = "GET",
    ) -> Dict[str, Any]:
        """
        Executes API call(s) and returns a standardized response dictionary.
        """
        result = {
            "status": "FAILED",
            "dataframe": None,
            "processed_files": [],
            "errors": [],
        }

        try:
            url = config.get("url")
            if not url:
                raise ValueError("Missing 'url' in config")

            headers = config.get("headers", {})
            params = config.get("params", {})
            body = config.get("body", {})
            auth = config.get("auth", None)
            fmt = config.get("format")
            timeout = config.get("timeout", 30)
            locations = config.get("locations", [])
            pagination_key = config.get("pagination_key")

            # Default headers
            if "Accept" not in headers:
                if fmt == "csv":
                    headers["Accept"] = "text/csv"
                elif fmt == "json":
                    headers["Accept"] = "application/json"
                else:
                    headers["Accept"] = "*/*"

            # Auth setup
            auth_tuple = self._get_auth(auth, headers, params)

            all_dataframes = []

            # Multi-location support
            if locations:
                for loc in locations:
                    if not isinstance(loc, dict) or "latitude" not in loc or "longitude" not in loc:
                        msg = f"Invalid location entry: {loc}"
                        self._log(msg, "WARN")
                        result["errors"].append(msg)
                        continue

                    lat, lon = loc["latitude"], loc["longitude"]
                    params.update({"latitude": lat, "longitude": lon})
                    self._log(f"Fetching data for lat={lat}, lon={lon}")

                    resp = self._make_request(url, method, headers, params, body, auth_tuple, timeout)
                    df_part = self._parse_response(resp, fmt)
                    df_part["latitude"] = lat
                    df_part["longitude"] = lon
                    all_dataframes.append(df_part)
            else:
                resp = self._make_request(url, method, headers, params, body, auth_tuple, timeout)
                df = self._parse_response(resp, fmt)
                all_dataframes.append(df)

            if not all_dataframes:
                msg = "No data retrieved from API(s)."
                self._log(msg, "WARN")
                result["errors"].append(msg)
                return result

            df_final = pd.concat(all_dataframes, ignore_index=True)

            # Pagination
            if pagination_key:
                try:
                    next_url = resp.json().get(pagination_key)
                    while next_url:
                        self._log(f"Fetching next page: {next_url}")
                        resp = self._make_request(next_url, method, headers, {}, body, auth_tuple, timeout)
                        df_next = self._parse_response(resp, fmt)
                        df_final = pd.concat([df_final, df_next], ignore_index=True)
                        next_url = resp.json().get(pagination_key)
                except Exception as e:
                    result["errors"].append(f"Pagination failed: {e}")

            spark_df = self.spark.createDataFrame(df_final)
            count = spark_df.count()
            self._log(f"✅ Created Spark DataFrame with {count} records and {len(spark_df.columns)} columns.")

            result["status"] = "SUCCESS"
            result["dataframe"] = spark_df
            return result

        except Exception as e:
            error_msg = f"{str(e)}\n{traceback.format_exc()}"
            self._log(f"❌ Error: {error_msg}", "ERROR")
            result["errors"].append(error_msg)
            return result

# COMMAND ----------

# ==============================================================
# 🌟 CLASS: DatabricksWorkflowOrchestrator
# ==============================================================
class DatabricksWorkflowOrchestrator:
    """
    Fully metadata-driven Databricks Workflow Orchestrator.
    Reads multiple job definitions from a single CSV and dynamically:
      - Builds job JSON
      - Creates/updates/deletes workflows
      - Supports schedule or event triggers
    """

    def __init__(self, csv_path: str, token_scope: str, token_key: str):
        try:
            self.csv_path = csv_path
            self.token = dbutils.secrets.get(token_scope, token_key)
            self.headers = {"Authorization": f"Bearer {self.token}"}
            self.df = None
            print("✅ Orchestrator initialized successfully.")
        except Exception as e:
            raise RuntimeError(f"Initialization failed: {e}")

    # ----------------------------------------------------------
    def read_csv(self) -> None:
        """Reads and validates the CSV metadata file."""
        try:
            self.df = pd.read_csv(self.csv_path)
            required_cols = ["job_name", "workspace_url", "task_key", "notebook_path"]
            missing = [c for c in required_cols if c not in self.df.columns]
            if missing:
                raise ValueError(f"Missing required columns: {missing}")
            print(f"📄 Loaded metadata for {self.df['job_name'].nunique()} jobs and {len(self.df)} tasks.")
        except Exception as e:
            raise RuntimeError(f"Error reading CSV file: {e}")

    # ----------------------------------------------------------
    def group_jobs(self) -> Dict[str, pd.DataFrame]:
        """Groups tasks by job_name for independent job creation."""
        return dict(tuple(self.df.groupby("job_name")))

    # ----------------------------------------------------------
    def build_tasks(self, job_df: pd.DataFrame) -> List[Dict[str, Any]]:
        """Builds a list of Databricks job tasks from a job's task rows."""
        tasks = []
        for _, row in job_df.iterrows():
            params = {}
            if pd.notna(row.get("parameters")):
                params = dict(item.split("=", 1) for item in str(row["parameters"]).split(";") if "=" in item)

            depends_on = []
            if pd.notna(row.get("depends_on")) and str(row["depends_on"]).strip():
                depends_on = [{"task_key": dep.strip()} for dep in row["depends_on"].split(";")]

            libraries = []
            if pd.notna(row.get("libraries")) and str(row["libraries"]).strip():
                for lib in str(row["libraries"]).split(";"):
                    lib = lib.strip()
                    if not lib:
                        continue
                    if lib.endswith(".jar"):
                        libraries.append({"jar": lib})
                    elif lib.startswith(("com.", "org.")):
                        libraries.append({"maven": {"coordinates": lib}})
                    else:
                        libraries.append({"pypi": {"package": lib}})

            task = {
                "task_key": row["task_key"],
                "depends_on": depends_on,
                "notebook_task": {
                    "notebook_path": row["notebook_path"],
                    "base_parameters": params,
                    "source": "WORKSPACE"
                },
                "job_cluster_key": row.get("cluster_key", "Job_cluster")
            }
            if libraries:
                task["libraries"] = libraries
            tasks.append(task)

        return tasks

    # ----------------------------------------------------------
    def build_cluster_config(self, job_df: pd.DataFrame) -> Dict[str, Any]:
        """Extracts cluster configuration for the job from the metadata."""
        first = job_df.iloc[0]
        return {
            "job_cluster_key": first.get("cluster_key", "Job_cluster"),
            "new_cluster": {
                "spark_version": first.get("spark_version", "16.4.x-scala2.12"),
                "node_type_id": first.get("node_type_id", "Standard_D4ds_v5"),
                "num_workers": int(first.get("num_workers", 8)),
                "azure_attributes": {
                    "first_on_demand": 1,
                    "availability": "SPOT_WITH_FALLBACK_AZURE",
                    "spot_bid_max_price": -1
                },
                "spark_env_vars": {
                    "PYSPARK_PYTHON": "/databricks/python3/bin/python3"
                },
                "enable_elastic_disk": True,
                "data_security_mode": "SINGLE_USER",
                "runtime_engine": "PHOTON"
            }
        }

    # ----------------------------------------------------------
    def build_schedule_trigger(self, job_df: pd.DataFrame) -> Dict[str, Any]:
        """Builds schedule or event trigger JSON based on metadata."""
        first = job_df.iloc[0]
        trigger_type = str(first.get("trigger_type", "manual")).lower()
        trigger = {}

        if trigger_type == "schedule" and pd.notna(first.get("cron_expression")):
            trigger["schedule"] = {
                "quartz_cron_expression": first["cron_expression"],
                "timezone_id": first.get("timezone", "UTC"),
                "pause_status": "UNPAUSED"
            }

        elif trigger_type == "event" and pd.notna(first.get("event_path")):
            trigger["trigger"] = {
                "file_arrival": {
                    "url": first["event_path"],
                    "min_time_between_triggers_seconds": int(first.get("min_interval", 300))
                }
            }
        return trigger

    # ----------------------------------------------------------
    def build_job_json(self, job_df: pd.DataFrame) -> Dict[str, Any]:
        """Constructs the full Databricks job JSON definition."""
        job_name = job_df.iloc[0]["job_name"]
        tasks = self.build_tasks(job_df)
        cluster = self.build_cluster_config(job_df)
        trigger = self.build_schedule_trigger(job_df)

        job_json = {
            "name": job_name,
            "tasks": tasks,
            "job_clusters": [cluster],
            "queue": {"enabled": True}
        }
        job_json.update(trigger)
        return job_json

    # ----------------------------------------------------------
    def get_existing_job_id(self, workspace_url: str, job_name: str) -> Optional[int]:
        """Finds if a job already exists by name."""
        try:
            url = f"{workspace_url}/api/2.1/jobs/list"
            resp = requests.get(url, headers=self.headers)
            if resp.status_code != 200:
                print(f"⚠️ Could not list jobs: {resp.text}")
                return None
            for job in resp.json().get("jobs", []):
                if job.get("settings", {}).get("name") == job_name:
                    return job["job_id"]
            return None
        except Exception as e:
            print(f"Error finding job ID: {e}")
            return None

    # ----------------------------------------------------------
    def create_or_update_job(self, workspace_url: str, job_json: Dict[str, Any]) -> None:
        """Creates or updates a Databricks job dynamically."""
        try:
            job_name = job_json["name"]
            job_id = self.get_existing_job_id(workspace_url, job_name)
            if job_id:
                url = f"{workspace_url}/api/2.1/jobs/reset"
                payload = {"job_id": job_id, "new_settings": job_json}
                action = "updated"
            else:
                url = f"{workspace_url}/api/2.1/jobs/create"
                payload = job_json
                action = "created"

            resp = requests.post(url, headers=self.headers, json=payload)
            if resp.status_code == 200:
                print(f"✅ Job '{job_name}' {action} successfully!")
            else:
                print(f"❌ Failed to {action} job '{job_name}': {resp.text}")
        except Exception as e:
            print(f"🚨 Job creation/update failed: {e}")

    # ----------------------------------------------------------
    def delete_job(self, workspace_url: str, job_name: str) -> None:
        """Deletes a Databricks job by name."""
        try:
            job_id = self.get_existing_job_id(workspace_url, job_name)
            if not job_id:
                print(f"⚠️ Job '{job_name}' not found for deletion.")
                return
            url = f"{workspace_url}/api/2.1/jobs/delete"
            resp = requests.post(url, headers=self.headers, json={"job_id": job_id})
            if resp.status_code == 200:
                print(f"🗑️ Job '{job_name}' deleted successfully!")
            else:
                print(f"❌ Failed to delete job '{job_name}': {resp.text}")
        except Exception as e:
            print(f"Error deleting job: {e}")

    # ----------------------------------------------------------
    def execute(self, delete: bool = False) -> None:
        """Main method to create/update/delete all jobs from CSV metadata."""
        try:
            self.read_csv()
            grouped_jobs = self.group_jobs()

            for job_name, job_df in grouped_jobs.items():
                workspace_url = job_df.iloc[0]["workspace_url"]
                job_json = self.build_job_json(job_df)

                if delete:
                    self.delete_job(workspace_url, job_name)
                else:
                    self.create_or_update_job(workspace_url, job_json)

        except Exception as e:
            print(f"🚨 Workflow orchestration failed: {e}")

# COMMAND ----------

# class PromoCalendarFileProcessor:
#     """
#     A PySpark-based class to process forecast Excel files and export or return transformed results.

#     Features:
#     ----------
#     ✅ Reads and flattens Excel-based forecast data
#     ✅ Returns result as PySpark DataFrame or writes to file
#     ✅ Supports CSV, XLSX, Parquet, and Delta formats
#     ✅ Append or overwrite modes
#     ✅ Uses structured logging instead of print()
#     ✅ Cleans data for safe Arrow conversion
#     """

#     def __init__(self, spark,log_level=logging.INFO):
#         # Initialize Spark Session
#         self.spark = spark

#         # Set up logging
#         logging.basicConfig(
#             level=log_level,
#             format="%(asctime)s - %(levelname)s - %(message)s",
#             handlers=[logging.StreamHandler()]
#         )
#         self.logger = logging.getLogger(__name__)

#         # Define headers and mappings
#         self.headers = [
#             "FiscalWeek", "WeekStartDate", "WeekEndDate", "ItemCode", "DescriptionEnglish",
#             "MajorCategory", "MinorCategory", "Discount", "Retailer",
#             "RetailerForecastedSalesQTY", "Branch", "BranchForecastedSalesQTY"
#         ]

#         self.branch_columns = [
#             "jeddah", "makkah", "madinah", "tabuk", "riyadh", "qassiem", "hail",
#             "sakaka", "dammam", "hasaa", "khamis", "jizan", "taif"
#         ]

#         self.retail_columns = [
#             "panda", "othaim", "danube", "bindawood", "tamimi", "farm", "carrefour",
#             "lulu", "usc", "nesto"
#         ]

#     # --------------------------------------------------------------------
#     # Utility Methods
#     # --------------------------------------------------------------------
#     def _sanitize_filename(self, time_str: str) -> str:
#         invalid_chars = ['<', '>', ':', '"', '/', '\\', '|', '?', '*']
#         for char in invalid_chars:
#             time_str = time_str.replace(char, '_')
#         return time_str
    
#     def _detect_valid_sheet(self, excel_file_path: str) -> str:
#         """
#         Detect the sheet that contains 'Week <number>' and return the one
#         with the highest week number.
#         Example matches: 'KA Week 40', 'UB Week 12'
#         """
#         try:
#             xl = pd.ExcelFile(excel_file_path, engine="openpyxl")
#             sheet_names = xl.sheet_names

#             valid_sheets = []

#             pattern = r"week\s*(\d{1,2})"

#             for sheet in sheet_names:
#                 match = re.search(pattern, sheet, re.IGNORECASE)
#                 if match:
#                     week_num = int(match.group(1))
#                     valid_sheets.append((sheet, week_num))

#             if not valid_sheets:
#                 self.logger.warning("No sheet with 'Week <number>' pattern found. Using first sheet.")
#                 return sheet_names[0]

#             # Pick the sheet with the highest week number
#             selected_sheet = max(valid_sheets, key=lambda x: x[1])[0]
#             self.logger.info(f"Auto-selected sheet: {selected_sheet}")

#             return selected_sheet

#         except Exception as e:
#             self.logger.error(f"Error detecting sheet name: {e}", exc_info=True)
#             return None

#     def _extract_dates_from_string(self, input_string: str):
#         date_pattern = r"(\d{2}-[A-Za-z]{3}-\d{4})"
#         dates = re.findall(date_pattern, input_string)
#         return (dates[0], dates[1]) if len(dates) == 2 else (None, None)

#     # --------------------------------------------------------------------
#     # Excel Reader and Transformer
#     # --------------------------------------------------------------------
#     def _read_excel_file(self, excel_file_path: str, sheet_name: str) -> pd.DataFrame:
#         """
#         Read and flatten Excel into pandas DataFrame.
#         """
#         self.logger.info(f"Reading Excel file: {excel_file_path}, Sheet: {sheet_name}")
#         row_start = 0
#         target_string = 'week #'

#         try:
#             if not sheet_name:
#                 sheet_name = self._detect_valid_sheet(excel_file_path)
#             total_rows = pd.read_excel(excel_file_path, sheet_name=sheet_name, engine='openpyxl').shape[0]
#             while row_start < total_rows:
#                 chunk = pd.read_excel(excel_file_path, sheet_name=sheet_name, engine='openpyxl',
#                                       skiprows=row_start, nrows=1)
#                 if not chunk.empty and target_string in str(chunk.iloc[0, 0]).lower():
#                     break
#                 row_start += 1

#             df = pd.read_excel(excel_file_path, sheet_name=sheet_name, engine='openpyxl',
#                                skiprows=row_start, header=1)
#             fiscal_week = df.columns[0]
#             start_date, end_date = self._extract_dates_from_string(fiscal_week)

#             new_data = []
#             for _, row in df.iterrows():
#                 for retail_column_name in row.index:
#                     if retail_column_name.strip().lower() in self.retail_columns:
#                         for branch_column_name in row.index:
#                             if branch_column_name.strip().lower() in self.branch_columns:
#                                 # Safe discount handling
#                                 discount_val = pd.to_numeric(row.iloc[17], errors="coerce")
#                                 discount_val = 0 if pd.isna(discount_val) else discount_val

#                                 new_data.append({
#                                     "FiscalWeek": fiscal_week,
#                                     "WeekStartDate": start_date,
#                                     "WeekEndDate": end_date,
#                                     "ItemCode": row.iloc[0],
#                                     "DescriptionEnglish": row.iloc[1],
#                                     "MajorCategory": row.iloc[2],
#                                     "MinorCategory": row.iloc[3],
#                                     "Discount": round(float(discount_val) * 100, 2),
#                                     "Retailer": retail_column_name,
#                                     "RetailerForecastedSalesQTY": row[retail_column_name],
#                                     "Branch": branch_column_name,
#                                     "BranchForecastedSalesQTY": row[branch_column_name]
#                                 })

#             self.logger.info(f"Excel file successfully flattened with {len(new_data)} records.")
#             return pd.DataFrame(new_data, columns=self.headers)

#         except Exception as e:
#             self.logger.error(f"Error processing Excel file: {e}", exc_info=True)
#             return pd.DataFrame()

#     # --------------------------------------------------------------------
#     # Data Cleaning Utility
#     # --------------------------------------------------------------------
#     def _clean_dataframe_for_spark(self, pdf: pd.DataFrame) -> pd.DataFrame:
#         """Clean and enforce data types for safe Arrow conversion."""
#         try:
#             # Replace Excel placeholders
#             pdf.replace(
#                 to_replace=["N/A", "n/a", "NULL", "null", "-", "--", " "],
#                 value=pd.NA,
#                 inplace=True
#             )

#             # Enforce numeric columns
#             for col in ["RetailerForecastedSalesQTY", "BranchForecastedSalesQTY", "Discount"]:
#                 if col in pdf.columns:
#                     pdf[col] = pd.to_numeric(pdf[col], errors="coerce")

#             # Fill missing numeric values
#             pdf.fillna(
#                 {"RetailerForecastedSalesQTY": 0, "BranchForecastedSalesQTY": 0, "Discount": 0},
#                 inplace=True
#             )

#             self.logger.info("Data cleaned and normalized for PySpark conversion.")
#             return pdf
#         except Exception as e:
#             self.logger.error(f"Error cleaning data for Spark: {e}", exc_info=True)
#             return pdf
        
#     # --------------------------------------------------------------------
#     # Public Entry Point
#     # --------------------------------------------------------------------
#     def process_file(
#         self,
#         read_path: str,
#         sheet_name: str,
#         action: str = 'return'  # Options: 'write', 'show', 'return'
#     ) -> DataFrame:
#         """
#         Process forecast Excel file and either:
#         - write to storage (write)
#         - display first rows (show)
#         - return as PySpark DataFrame (return)
#         """
#         pdf = self._read_excel_file(read_path, sheet_name)

#         if pdf.empty:
#             self.logger.warning("No data available after transformation.")
#             return None

#         pdf = self._clean_dataframe_for_spark(pdf)

#         # Convert safely to Spark
#         sdf = self.spark.createDataFrame(pdf)

#         if action == 'show':
#             display(sdf)

#         elif action == 'return':
#             return sdf

#         else:
#             self.logger.warning("Invalid action. Choose from 'write', 'show', or 'return'.")

#         return sdf

# COMMAND ----------

class PromoCalendarProcessingError(Exception):
    """Custom exception for promo calendar processing errors."""
    pass


class PromoCalendarReader:
    """
    Reads promo calendar Excel files with:
        • Retailer sheet
        • Branch sheet
    Performs validation, cleaning, merging and returns final PySpark DataFrame.
    """

    REQUIRED_COLUMNS = {
        "Retailer": [
            "Fiscal Week", "WeekStartDate", "WeekEndDate",
            "ItemCode", "Retailer", "DescriptionEnglish",
            "MajorCategory", "MinorCategory", "Discount",
            "RetailerForecastedSalesQTY"
        ],
        "Branch": [
            "Fiscal Week", "WeekStartDate", "WeekEndDate",
            "ItemCode", "Branch", "DescriptionEnglish",
            "MajorCategory", "MinorCategory", "Discount",
            "BranchForecastedSalesQTY"
        ]
    }

    def __init__(self, spark: SparkSession, logger):
        self.spark = spark
        self.logger = logger

    # =====================================================================
    # CLEANERS
    # =====================================================================

    def _clean_discount(self, value):
        """Remove % and convert to float. Invalid values become NULL."""
        try:
            if pd.isna(value):
                return None

            val = str(value).strip()

            excel_errors = ["#DIV/0!", "#N/A", "#VALUE!", "#REF!", "#NULL!", "#NUM!"]
            if val in excel_errors:
                return None

            val = val.replace("%", "").strip()

            if val == "":
                return None

            return float(val)

        except Exception:
            self.logger.warning(f"Failed discount parse '{value}' → NULL")
            return None

    def _clean_qty(self, value):
        """Convert ForecastedSalesQTY to float; invalid becomes NULL."""
        try:
            if pd.isna(value):
                return None

            val = str(value).strip()

            # Excel errors → NULL
            excel_errors = ["#DIV/0!", "#N/A", "#VALUE!", "#REF!", "#NULL!", "#NUM!"]
            if val in excel_errors:
                return None

            if val == "":
                return None

            # NEW: remove thousands separators like 1,500
            val = val.replace(",", "").strip()

            return float(val)

        except Exception:
            self.logger.warning(f"Failed ForecastedSalesQTY parse '{value}' → NULL")
            return None


        except Exception:
            self.logger.warning(f"Failed ForecastedSalesQTY parse '{value}' → NULL")
            return None

    # =====================================================================
    # DATE PARSER (UPDATED TO SUPPORT 5-Nov, 05-Nov, all variations)
    # =====================================================================

    def _parse_dates(self, fiscal_week: str):
        """
        Extracts week start/end dates from Fiscal Week string.
        Example formats supported:
            Week # 45 From 5-Nov-2025 till 11-Nov-2025
            Week #45 From 05-Nov-2025 to 11-Nov-2025
        """
        try:
            if not isinstance(fiscal_week, str):
                return None, None

            # Normalize text
            text = fiscal_week.replace("–", "-").replace("—", "-")
            text = text.replace("Till", "till").replace("TILL", "till")
            text = text.replace("FROM", "From")

            # Match TWO date patterns anywhere in the string
            pattern = r"(\d{1,2}-[A-Za-z]{3}-\d{4}).*?(\d{1,2}-[A-Za-z]{3}-\d{4})"
            m = re.search(pattern, text)

            if m:
                start_raw = m.group(1)
                end_raw = m.group(2)

                start = datetime.strptime(start_raw, "%d-%b-%Y").strftime("%Y-%m-%d")
                end = datetime.strptime(end_raw, "%d-%b-%Y").strftime("%Y-%m-%d")

                return start, end

            self.logger.warning(f"Unable to parse dates from Fiscal Week: {fiscal_week}")
            return None, None

        except Exception as e:
            self.logger.warning(f"Date parsing error for '{fiscal_week}': {e}")
            return None, None

    # =====================================================================
    # VALIDATION
    # =====================================================================

    def _validate_columns(self, df: pd.DataFrame, sheet_name: str):
        missing = [col for col in self.REQUIRED_COLUMNS[sheet_name] if col not in df.columns]
        if missing:
            raise PromoCalendarProcessingError(
                f"Missing required columns in sheet '{sheet_name}': {missing}"
            )

    # =====================================================================
    # MAIN EXECUTION
    # =====================================================================

    def read_excel(self, excel_path: str):
        """Reads file → validates → cleans → merges → returns Spark DataFrame."""

        try:
            if not os.path.exists(excel_path):
                raise PromoCalendarProcessingError(f"File not found: {excel_path}")

            self.logger.info(f"Reading Excel file: {excel_path}")
            xls = pd.ExcelFile(excel_path)

            if "Retailer" not in xls.sheet_names:
                raise PromoCalendarProcessingError("Missing sheet: Retailer")

            if "Branch" not in xls.sheet_names:
                raise PromoCalendarProcessingError("Missing sheet: Branch")

            df_r = pd.read_excel(excel_path, sheet_name="Retailer")
            df_b = pd.read_excel(excel_path, sheet_name="Branch")

            self._validate_columns(df_r, "Retailer")
            self._validate_columns(df_b, "Branch")

            # Clean discount
            df_r["Discount"] = df_r["Discount"].apply(self._clean_discount)
            df_b["Discount"] = df_b["Discount"].apply(self._clean_discount)

            # Rename & clean qty
            df_r.rename(columns={
                "RetailerForecastedSalesQTY": "ForecastedSalesQTY",
                "Retailer": "Object"
            }, inplace=True)

            df_b.rename(columns={
                "BranchForecastedSalesQTY": "ForecastedSalesQTY",
                "Branch": "Object"
            }, inplace=True)

            df_r["ForecastedSalesQTY"] = df_r["ForecastedSalesQTY"].apply(self._clean_qty)
            df_b["ForecastedSalesQTY"] = df_b["ForecastedSalesQTY"].apply(self._clean_qty)

            df_r["ObjectType"] = "Retailer"
            df_b["ObjectType"] = "Branch"

            # PARSE DATES
            df_r["WeekStartDate"], df_r["WeekEndDate"] = zip(*df_r["Fiscal Week"].apply(self._parse_dates))
            df_b["WeekStartDate"], df_b["WeekEndDate"] = zip(*df_b["Fiscal Week"].apply(self._parse_dates))

            # Final structure
            final_cols = [
                "Fiscal Week", "WeekStartDate", "WeekEndDate",
                "ItemCode", "ObjectType", "Object",
                "DescriptionEnglish", "MajorCategory", "MinorCategory",
                "ForecastedSalesQTY", "Discount"
            ]

            df_final = pd.concat([df_r[final_cols], df_b[final_cols]], ignore_index=True)

            self.logger.info(f"Final merged records: {len(df_final)}")

            # Convert to Spark DataFrame
            spark_df = self.spark.createDataFrame(df_final)

            self.logger.info("Successfully converted to PySpark DataFrame.")
            return spark_df

        except PromoCalendarProcessingError as e:
            self.logger.error(f"Promo Calendar Error: {e}")
            raise

        except Exception as e:
            self.logger.error(f"Unexpected error: {e}")
            raise PromoCalendarProcessingError(f"Unexpected error occurred: {e}")

# COMMAND ----------

def trim_cols(df):
    for col in df.columns:
        if dict(df.dtypes)[col] == "string":
            df = df.withColumn(col, F.trim(F.col(col)))
    return df

# COMMAND ----------

def generate_fact_forecast_id(df: DataFrame, key_columns: list, delimiter: str = "", id_column: str = "FactForecastId") -> DataFrame:
    """
    Generates a unique FactForecastId column by combining the given primary key columns.
    Supports date columns (converted to yyyyMMdd format).

    Parameters
    ----------
    df : DataFrame
        Input PySpark DataFrame.
    key_columns : list
        List of column names that form the primary key.
    delimiter : str, optional
        Separator between concatenated values. Default is "".

    Returns
    -------
    DataFrame
        Input DataFrame with an additional column `FactForecastId`.
    """

    # Validate inputs
    if not isinstance(df, DataFrame):
        raise TypeError("Input must be a PySpark DataFrame.")
    if not key_columns or not isinstance(key_columns, list):
        raise ValueError("key_columns must be a non-empty list of column names.")

    # Process columns — handle date columns properly
    processed_cols = []
    for col_name in key_columns:
        dtype = dict(df.dtypes).get(col_name)
        if dtype is None:
            raise ValueError(f"Column '{col_name}' not found in DataFrame.")
        if "date" in dtype or "timestamp" in dtype:
            # Convert date to string format yyyyMMdd for stable ID
            processed_cols.append(F.date_format(F.col(col_name), "yyyyMMdd"))
        else:
            processed_cols.append(F.col(col_name).cast("string"))

    # Combine columns with delimiter to form FactForecastId
    df = df.withColumn(id_column, F.concat_ws(delimiter, *processed_cols))

    return df

# COMMAND ----------

def load_data_from_sql(
    spark,
    sql_client,
    logger,
    query: str,
    target_table: str
    
):
    """
    Generic, optimized ETL loader that reads data via JDBC and writes to a SQL table or view.
    
    ✅ Supports both TRUNCATE + INSERT and APPEND operations
    ✅ Handles decimal overflow sanitization
    ✅ Auto-coalesces small DataFrames to reduce overhead
    ✅ Raises detailed, debuggable error messages
    
    Parameters
    ----------
    spark : SparkSession
        Active Spark session.
    sql_client : object
        SQL client instance with `execute_sql()` and `insert()` methods.
    logger : object
        Logging instance.
    query : str
        SQL or TVF query (e.g. "SELECT * FROM dbo.fn_Forecast_KPIs_Current(NULL)").
    target_table : str
        Target SQL table or view name.
    
    Returns
    -------
    dict
        Result dictionary from SQL client insert operation.
    """
    try:
        start_time = datetime.now()
        logger.info(f"🔹 [{target_table}] - Load started at {start_time}")
        logger.info(f"Executing query: {query}")

        # --- Step 1: Read source data
        df_res = sql_client.fetch(query = query)
        if df_res.get("status") != "SUCCESS":
            raise RuntimeError(f"❌ Query failed: {df_res.get('error')}")

        df = df_res.get("dataframe")
        record_count = df.count()
        logger.info(f"✅ Query executed successfully. Records fetched: {record_count}")

        # --- Step 5: Insert into target
        logger.info(f"Inserting into {target_table}")
        insert_res = sql_client.insert(df=df, table=target_table)

        if insert_res.get("status") != "SUCCESS":
            raise RuntimeError(f"❌ Insert failed for {target_table}: {insert_res.get('error')}")

        end_time = datetime.now()
        rows_written = insert_res.get("rows_written", "?")
        duration = (end_time - start_time).total_seconds()

        logger.info(f"✅ [{target_table}] Load completed — {rows_written} rows written in {duration:.2f}s.")
        return insert_res

    except Exception as e:
        error_msg = (
            f"🔥 ETL Load Failure for [{target_table}] | Query: {query} | "
            f"Time: {datetime.now()} | Error: {str(e)}"
        )
        logger.error(error_msg, exc_info=True)
        raise RuntimeError(error_msg) from e

# COMMAND ----------

def is_empty(df: DataFrame):
    return len(df.limit(1).collect()) == 0

# COMMAND ----------

class RuleAndNotificationPandas:
    """
    Safe, decimal-compatible, division-safe, pandas-based alert engine.
    """

    # --------------------------------------------------------------------
    # Initialization
    # --------------------------------------------------------------------
    def __init__(self, df_fact: pd.DataFrame, config: Dict[str, Any], dimension_column: str):

        df_fact.columns = [c.strip().strip("'").strip('"').strip() for c in df_fact.columns]
        self.df_fact = df_fact.copy()

        self._sanitize_numeric_columns()          # 🔥 NEW: Fix decimals globally

        self.config = config or {}
        self.dimension_column = dimension_column
        self.alert_run_on = datetime.now()
        self.logger = self._setup_logger()
        self._prepare_config()

        self.alert_df = self.create_empty_alert_df()

        # Precompute month labels
        self._m_minus_1_label = self._format_month_label(self._add_months(self.alert_run_on, -1))
        self._m_minus_2_label = self._format_month_label(self._add_months(self.alert_run_on, -2))
        self._m_label       = self._format_month_label(self._add_months(self.alert_run_on, 0))
        self._m_plus_1_label = self._format_month_label(self._add_months(self.alert_run_on, 1))

        self.logger.info(f"Initialized alert engine. M-1={self._m_minus_1_label}, M+1={self._m_plus_1_label}")

    # --------------------------------------------------------------------
    # SAFE UTILITIES
    # --------------------------------------------------------------------
    def _sanitize_numeric_columns(self):
        """Convert every object column that looks numeric into float."""
        for col in self.df_fact.columns:
            if self.df_fact[col].dtype == "object":
                self.df_fact[col] = pd.to_numeric(self.df_fact[col], errors="ignore")

    def try_divide(self, numerator, denominator):
        """SAFE: Handles Decimal, float, None, NaN, strings."""
        num = pd.to_numeric(numerator, errors="coerce")
        den = pd.to_numeric(denominator, errors="coerce")
        with np.errstate(divide="ignore", invalid="ignore"):
            return np.where((den == 0) | (pd.isna(den)), np.nan, num / den)

    def _setup_logger(self):
        logger = logging.getLogger("RuleAndNotificationPandas")
        if not logger.handlers:
            handler = logging.StreamHandler()
            formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
            handler.setFormatter(formatter)
            logger.addHandler(handler)
            logger.setLevel(logging.INFO)
        return logger

    def _prepare_config(self):
        defaults = {
            "date_column": "FirstDateOfMonth",
            "fa_column": "ForecastAccuracy",
            "fb_column": "ForecastBias",
            "forecast_confidence_column": "ForecastConfidencePct",
            "projected_revenue_column": "Projected_Revenue_SAR",
            "hrv_column": "HighRisk_Volume",
            "market_share_column": "MarketSharePct",
            "sku_column":"SKUGroup"
        }
        for k, v in defaults.items():
            self.config.setdefault(k, v)

    def _resolve_column(self, df, col_name):
        clean_cols = {c.lower().replace("_", ""): c for c in df.columns}
        key = col_name.lower().replace("_", "")
        if key in clean_cols:
            return clean_cols[key]
        raise KeyError(f"Column '{col_name}' not found. Available: {list(df.columns)}")

    def _add_months(self, dt: datetime, months: int):
        year = dt.year + ((dt.month - 1 + months) // 12)
        month = ((dt.month - 1 + months) % 12) + 1
        return datetime(year, month, 1)

    def _format_month_label(self, dt: datetime):
        return dt.strftime("%b’%y")

    def create_empty_alert_df(self):
        return pd.DataFrame(columns=[
            "alert_main_category", "alert_sub_category", "SKUGroup",
            "alert_custom_message", "element", "arrow", "alert_info", "alert_value"
        ])

    def _is_empty(self, df: pd.DataFrame):
        return df is None or df.empty

    def _format_alert_message(self, df: pd.DataFrame, template_func):
        """Safely formats alert message row-by-row"""
        return df.apply(template_func, axis=1)

    # ----------------------------
    # PAST PERFORMANCE RULES
    # ----------------------------

    def rule_severe_accuracy_drop(self, threshold=2.0, n=2):
        """
        Past Performance → Severe Accuracy Drop
        Month-safe implementation with true consecutive-month logic
        """

        cfg = self.config
        df = self.df_fact.copy()

        dim = self.dimension_column
        date_col = self._resolve_column(df, cfg["date_column"])
        fa_col = self._resolve_column(df, cfg["fa_column"])
        sku = self._resolve_column(df, cfg["sku_column"])

        # --------------------------------------------------
        # 1. Normalize to month level (CRITICAL FIX)
        # --------------------------------------------------
        df["month_start"] = (
            pd.to_datetime(df[date_col])
            .dt.to_period("M")
            .dt.to_timestamp()
        )

        # One row per (dimension, SKU, month)
        df_monthly = (
            df.groupby([dim, sku, "month_start"], as_index=False)
            .agg({fa_col: "mean"})   # mean / last / max as per business rule
        )

        # Convert accuracy to percentage
        df_monthly[fa_col] = df_monthly[fa_col] * 100

        # --------------------------------------------------
        # 2. True month-to-month comparison
        # --------------------------------------------------
        df_monthly = df_monthly.sort_values([dim, sku, "month_start"])

        df_monthly["prev_fa"] = (
            df_monthly.groupby([dim, sku])[fa_col].shift(1)
        )

        df_monthly["fa_drop"] = (
            df_monthly["prev_fa"] - df_monthly[fa_col]
        ).round(2)

        df_monthly["drop_flag"] = (df_monthly["fa_drop"] > threshold).astype(int)

        # Rolling N consecutive month drops
        df_monthly["rolling_drop"] = (
            df_monthly.groupby([dim, sku])["drop_flag"]
            .transform(lambda x: x.rolling(n, min_periods=n).sum())
        )

        df_monthly["month"] = df_monthly["month_start"].dt.strftime("%b’%y")
        df_monthly["prev_month"] = (
            df_monthly.groupby([dim, sku])["month"].shift(1)
        )

        # --------------------------------------------------
        # 3. Filter valid alerts (true M-1 only)
        # --------------------------------------------------
        df_target = df_monthly[
            (df_monthly["rolling_drop"] >= n) &
            (df_monthly["month"] == self._m_minus_1_label) &
            (df_monthly["month"] != df_monthly["prev_month"])
        ].copy()

        if df_target.empty:
            return

        # --------------------------------------------------
        # 4. Alert metadata
        # --------------------------------------------------
        df_target["alert_main_category"] = "Past Performance Alerts"
        df_target["alert_sub_category"] = "Severe Accuracy Drop"
        df_target["element"] = df_target[dim]
        df_target["arrow"] = "down"
        df_target["alert_value"] = df_target[fa_col].round(2)

        # --------------------------------------------------
        # 5. Alert message template (month-safe)
        # --------------------------------------------------
        def _template(x):
            return (
                f"Severe Accuracy Drop – {x[dim]}: "
                f"Forecast Accuracy for SKUGroup {x[sku]} dropped to "
                f"{round(x[fa_col], 2)}% in {x['month']} "
                f"(vs. {round(x['prev_fa'], 2)}% in {x['prev_month']})"
            )

        df_target["alert_custom_message"] = self._format_alert_message(
            df_target, _template
        )

        # --------------------------------------------------
        # 6. Alert info payload
        # --------------------------------------------------
        df_target["alert_info"] = df_target.apply(
            lambda x: str({
                "month": x["month"],
                "prev_month": x["prev_month"],
                "fa": round(x[fa_col], 2),
                "prev_fa": round(x["prev_fa"], 2),
                "fa_drop": round(x["fa_drop"], 2),
                "consecutive_drops": int(x["rolling_drop"]),
            }),
            axis=1,
        )

        # --------------------------------------------------
        # 7. Append to master alert dataframe
        # --------------------------------------------------
        self.alert_df = pd.concat(
            [
                self.alert_df,
                df_target[
                    [
                        "alert_main_category",
                        "alert_sub_category",
                        sku,
                        "alert_custom_message",
                        "element",
                        "arrow",
                        "alert_info",
                        "alert_value",
                    ]
                ],
            ],
            ignore_index=True,
        )


    def rule_chronic_low_accuracy(self, threshold=65.0, n=3):
        """
        Past Performance → Chronic Low Accuracy
        Month-safe implementation with true consecutive-month logic
        """

        cfg = self.config
        df = self.df_fact.copy()

        dim = self.dimension_column
        date_col = self._resolve_column(df, cfg["date_column"])
        fa_col = self._resolve_column(df, cfg["fa_column"])
        sku = self._resolve_column(df, cfg["sku_column"])

        # --------------------------------------------------
        # 1. Normalize to month level (CRITICAL FIX)
        # --------------------------------------------------
        df["month_start"] = (
            pd.to_datetime(df[date_col])
            .dt.to_period("M")
            .dt.to_timestamp()
        )

        # One row per (dimension, SKU, month)
        df_monthly = (
            df.groupby([dim, sku, "month_start"], as_index=False)
            .agg({fa_col: "mean"})   # mean / last / max per business rule
        )

        # Convert accuracy to percentage
        df_monthly[fa_col] = df_monthly[fa_col] * 100

        # --------------------------------------------------
        # 2. True month-based rolling logic
        # --------------------------------------------------
        df_monthly = df_monthly.sort_values([dim, sku, "month_start"])

        df_monthly["low_flag"] = (df_monthly[fa_col] < threshold).astype(int)

        # Require N consecutive months below threshold
        df_monthly["rolling_low"] = (
            df_monthly.groupby([dim, sku])["low_flag"]
            .transform(lambda x: x.rolling(n, min_periods=n).sum())
        )

        # Max accuracy within the N-month window (severity indicator)
        df_monthly["max_fa_pct"] = (
            df_monthly.groupby([dim, sku])[fa_col]
            .transform(lambda x: x.rolling(n, min_periods=n).max())
        )

        df_monthly["month"] = df_monthly["month_start"].dt.strftime("%b’%y")

        # --------------------------------------------------
        # 3. Filter valid alerts (true M-1 only)
        # --------------------------------------------------
        df_target = df_monthly[
            (df_monthly["rolling_low"] >= n) &
            (df_monthly["month"] == self._m_minus_1_label)
        ].copy()

        if df_target.empty:
            return

        # --------------------------------------------------
        # 4. Alert metadata
        # --------------------------------------------------
        df_target["alert_main_category"] = "Past Performance Alerts"
        df_target["alert_sub_category"] = "Chronic Low Accuracy"
        df_target["element"] = df_target[dim]
        df_target["arrow"] = "down"

        # Worst-case accuracy in the streak (lower is worse)
        df_target["alert_value"] = df_target["max_fa_pct"].round(2)

        # --------------------------------------------------
        # 5. Alert message template (month-safe)
        # --------------------------------------------------
        def _template(x):
            return (
                f"Chronic Low Accuracy – {x[dim]}: "
                f"Forecast Accuracy for SKUGroup {x[sku]} "
                f"has remained below {threshold}% for the past {n} months "
                f"(best accuracy: {round(x['alert_value'], 2)}%)"
            )

        df_target["alert_custom_message"] = df_target.apply(_template, axis=1)

        # --------------------------------------------------
        # 6. Alert info payload
        # --------------------------------------------------
        df_target["alert_info"] = df_target.apply(
            lambda x: str({
                "month": x["month"],
                "threshold": threshold,
                "n_months": n,
                "best_accuracy_pct": round(x["alert_value"], 2),
            }),
            axis=1,
        )

        # --------------------------------------------------
        # 7. Append to master alert dataframe
        # --------------------------------------------------
        self.alert_df = pd.concat(
            [
                self.alert_df,
                df_target[
                    [
                        "alert_main_category",
                        "alert_sub_category",
                        sku,
                        "alert_custom_message",
                        "element",
                        "arrow",
                        "alert_info",
                        "alert_value",
                    ]
                ],
            ],
            ignore_index=True,
        )


    def rule_bias_skew_overforecasting(self, threshold=15.0):
        """
        Past Performance → Bias Skew – Over Forecasting
        Month-safe implementation (true M vs M-1 comparison)
        """

        cfg = self.config
        df = self.df_fact.copy()

        dim = self.dimension_column
        date_col = self._resolve_column(df, cfg["date_column"])
        fb_col = self._resolve_column(df, cfg["fb_column"])
        sku = self._resolve_column(df, cfg["sku_column"])

        # --------------------------------------------------
        # 1. Normalize to month level (critical fix)
        # --------------------------------------------------
        df["month_start"] = (pd.to_datetime(df[date_col]).dt.to_period("M").dt.to_timestamp())

        # Aggregate → ONE row per (dimension, SKU, month)
        df_monthly = (
            df.groupby([dim, sku, "month_start"], as_index=False)
            .agg({fb_col: "mean"})   # use mean / max / last as per business rule
        )

        # Convert bias to percentage
        df_monthly[fb_col] = df_monthly[fb_col] * 100

        # --------------------------------------------------
        # 2. True month-to-month comparison
        # --------------------------------------------------
        df_monthly = df_monthly.sort_values([dim, sku, "month_start"])

        df_monthly["prev_bias"] = (
            df_monthly.groupby([dim, sku])[fb_col].shift(1)
        )

        df_monthly["month"] = df_monthly["month_start"].dt.strftime("%b’%y")
        df_monthly["prev_month"] = (
            df_monthly.groupby([dim, sku])["month"].shift(1)
        )

        # --------------------------------------------------
        # 3. Filter only valid over-forecasting cases (M vs M-1)
        # --------------------------------------------------
        df_target = df_monthly[
            (df_monthly[fb_col] > threshold) &
            (df_monthly["prev_bias"] > threshold) &
            (df_monthly["month"] == self._m_minus_1_label) &
            (df_monthly["month"] != df_monthly["prev_month"])
        ].copy()

        if df_target.empty:
            return

        # --------------------------------------------------
        # 4. Alert metadata
        # --------------------------------------------------
        df_target["alert_main_category"] = "Past Performance Alerts"
        df_target["alert_sub_category"] = "Bias Skew – Over Forecasting"
        df_target["element"] = df_target[dim]
        df_target["arrow"] = "down"
        df_target["alert_value"] = df_target[fb_col].round(2)

        # --------------------------------------------------
        # 5. Alert message template
        # --------------------------------------------------
        def _template(x):
            return (
                f"Bias Skew – Over Forecasting – {x[dim]}: "
                f"Forecast Bias for SKUGroup {x[sku]} was consistently positive "
                f"at +{round(x[fb_col], 1)}% in {x['month']} and "
                f"+{round(x['prev_bias'], 1)}% in {x['prev_month']}, "
                f"suggesting systematic over-forecasting"
            )

        df_target["alert_custom_message"] = self._format_alert_message(
            df_target, _template
        )

        # --------------------------------------------------
        # 6. Alert info payload
        # --------------------------------------------------
        df_target["alert_info"] = df_target.apply(
            lambda x: str({
                "month": x["month"],
                "bias": round(x[fb_col], 2),
                "prev_month": x["prev_month"],
                "prev_bias": round(x["prev_bias"], 2)
            }),
            axis=1,
        )

        # --------------------------------------------------
        # 7. Append to master alert dataframe
        # --------------------------------------------------
        self.alert_df = pd.concat(
            [
                self.alert_df,
                df_target[
                    [
                        "alert_main_category",
                        "alert_sub_category",
                        sku,
                        "alert_custom_message",
                        "element",
                        "arrow",
                        "alert_info",
                        "alert_value",
                    ]
                ],
            ],
            ignore_index=True,
        )


    def rule_bias_skew_underforecasting(self, threshold=15.0):
        """
        Past Performance → Bias Skew – Under Forecasting
        Month-safe implementation (true M vs M-1 comparison)
        """

        cfg = self.config
        df = self.df_fact.copy()

        dim = self.dimension_column
        date_col = self._resolve_column(df, cfg["date_column"])
        fb_col = self._resolve_column(df, cfg["fb_column"])
        sku = self._resolve_column(df, cfg["sku_column"])

        # --------------------------------------------------
        # 1. Normalize to month level (CRITICAL FIX)
        # --------------------------------------------------
        df["month_start"] = (
            pd.to_datetime(df[date_col])
            .dt.to_period("M")
            .dt.to_timestamp()
        )

        # One row per (dimension, SKU, month)
        df_monthly = (
            df.groupby([dim, sku, "month_start"], as_index=False)
            .agg({fb_col: "mean"})   # mean / last as per business rule
        )

        # Convert bias to percentage
        df_monthly[fb_col] = df_monthly[fb_col] * 100

        # --------------------------------------------------
        # 2. True month-to-month comparison
        # --------------------------------------------------
        df_monthly = df_monthly.sort_values([dim, sku, "month_start"])

        df_monthly["prev_bias"] = (
            df_monthly.groupby([dim, sku])[fb_col].shift(1)
        )

        df_monthly["month"] = df_monthly["month_start"].dt.strftime("%b’%y")
        df_monthly["prev_month"] = (
            df_monthly.groupby([dim, sku])["month"].shift(1)
        )

        # --------------------------------------------------
        # 3. Filter under-forecasting cases (true M-1 only)
        # --------------------------------------------------
        df_target = df_monthly[
            (df_monthly[fb_col] < -threshold) &
            (df_monthly["prev_bias"] < -threshold) &
            (df_monthly["month"] == self._m_minus_1_label) &
            (df_monthly["month"] != df_monthly["prev_month"])
        ].copy()

        if df_target.empty:
            return

        # --------------------------------------------------
        # 4. Alert metadata
        # --------------------------------------------------
        df_target["alert_main_category"] = "Past Performance Alerts"
        df_target["alert_sub_category"] = "Bias Skew – Under Forecasting"
        df_target["element"] = df_target[dim]
        df_target["arrow"] = "down"
        df_target["alert_value"] = df_target[fb_col].round(2)

        # --------------------------------------------------
        # 5. Alert message template
        # --------------------------------------------------
        def _template(x):
            return (
                f"Bias Skew – Under Forecasting – {x[dim]}: "
                f"Forecast Bias for SKUGroup {x[sku]} was "
                f"{round(x[fb_col], 1)}% in {x['month']} and "
                f"{round(x['prev_bias'], 1)}% in {x['prev_month']}, "
                f"indicating a recurring under-forecasting trend"
            )

        df_target["alert_custom_message"] = self._format_alert_message(
            df_target, _template
        )

        # --------------------------------------------------
        # 6. Alert info payload
        # --------------------------------------------------
        df_target["alert_info"] = df_target.apply(
            lambda x: str({
                "month": x["month"],
                "bias": round(x[fb_col], 2),
                "prev_month": x["prev_month"],
                "prev_bias": round(x["prev_bias"], 2),
            }),
            axis=1,
        )

        # --------------------------------------------------
        # 7. Append to master alert dataframe
        # --------------------------------------------------
        self.alert_df = pd.concat(
            [
                self.alert_df,
                df_target[
                    [
                        "alert_main_category",
                        "alert_sub_category",
                        sku,
                        "alert_custom_message",
                        "element",
                        "arrow",
                        "alert_info",
                        "alert_value",
                    ]
                ],
            ],
            ignore_index=True,
        )


    def rule_sudden_accuracy_volatility(self, threshold=10.0, n=6):
        """
        Past Performance → Sudden Accuracy Volatility
        Month-safe implementation (true rolling N-month stddev)
        """

        cfg = self.config
        df = self.df_fact.copy()

        dim = self.dimension_column
        date_col = self._resolve_column(df, cfg["date_column"])
        fa_col = self._resolve_column(df, cfg["fa_column"])
        sku = self._resolve_column(df, cfg["sku_column"])

        # --------------------------------------------------
        # 1. Normalize to month level (CRITICAL FIX)
        # --------------------------------------------------
        df["month_start"] = (
            pd.to_datetime(df[date_col])
            .dt.to_period("M")
            .dt.to_timestamp()
        )

        # One row per (dimension, SKU, month)
        df_monthly = (
            df.groupby([dim, sku, "month_start"], as_index=False)
            .agg({fa_col: "mean"})   # mean / last per business rule
        )

        # Convert accuracy to percentage
        df_monthly[fa_col] = df_monthly[fa_col] * 100

        # --------------------------------------------------
        # 2. Rolling N-month stddev (calendar-safe)
        # --------------------------------------------------
        df_monthly = df_monthly.sort_values([dim, sku, "month_start"])

        df_monthly["fa_stddev"] = (
            df_monthly.groupby([dim, sku])[fa_col]
            .transform(lambda x: x.rolling(n, min_periods=n).std())
        )

        # Percentage change vs previous month’s stddev
        df_monthly["fa_stddev_pct_change"] = (
            df_monthly.groupby([dim, sku])["fa_stddev"]
            .pct_change(fill_method=None) * 100
        )

        df_monthly["month"] = df_monthly["month_start"].dt.strftime("%b’%y")

        # --------------------------------------------------
        # 3. Filter alerts (latest completed month only)
        # --------------------------------------------------
        df_target = df_monthly[
            (df_monthly["month"] == self._m_minus_1_label) &
            (df_monthly["fa_stddev"].notna()) &
            (df_monthly["fa_stddev_pct_change"].abs() > threshold)
        ].copy()

        if df_target.empty:
            return

        # --------------------------------------------------
        # 4. Alert metadata
        # --------------------------------------------------
        df_target["alert_main_category"] = "Past Performance Alerts"
        df_target["alert_sub_category"] = "Sudden Accuracy Volatility"
        df_target["element"] = df_target[dim]
        df_target["arrow"] = "down"
        df_target["alert_value"] = df_target["fa_stddev"].round(2)

        # --------------------------------------------------
        # 5. Alert message template
        # --------------------------------------------------
        def _template(x):
            return (
                f"Sudden Accuracy Volatility – {x[dim]}: "
                f"Forecast Accuracy for SKUGroup {x[sku]} showed high volatility "
                f"with a standard deviation of {round(x['fa_stddev'], 1)}% "
                f"over the last {n} months, indicating unstable forecasting performance"
            )

        df_target["alert_custom_message"] = self._format_alert_message(
            df_target, _template
        )

        # --------------------------------------------------
        # 6. Alert info payload
        # --------------------------------------------------
        df_target["alert_info"] = df_target.apply(
            lambda x: str({
                "month": x["month"],
                "stddev_last_n_months": round(x["fa_stddev"], 2),
                "stddev_pct_change": round(x["fa_stddev_pct_change"], 2),
                "window_months": n
            }),
            axis=1,
        )

        # --------------------------------------------------
        # 7. Append to master alert dataframe
        # --------------------------------------------------
        self.alert_df = pd.concat(
            [
                self.alert_df,
                df_target[
                    [
                        "alert_main_category",
                        "alert_sub_category",
                        sku,
                        "alert_custom_message",
                        "element",
                        "arrow",
                        "alert_info",
                        "alert_value",
                    ]
                ],
            ],
            ignore_index=True,
        )


    # ----------------------------
    # FUTURE FORECAST RULES
    # ----------------------------

    def rule_low_forecast_confidence_key_category(self, conf_threshold=65.0):
        """Future Forecast → Low Forecast Confidence in Key Category"""

        cfg, df, dim = self.config, self.df_fact.copy(), self.dimension_column
        date_col, conf_col, mkt_col, sku = (
            self._resolve_column(df, cfg["date_column"]),
            self._resolve_column(df, cfg["forecast_confidence_column"]),
            self._resolve_column(df, cfg["market_share_column"]),
            self._resolve_column(df, cfg["sku_column"]),
        )

        df["month"] = pd.to_datetime(df[date_col]).dt.strftime("%b’%y")
        df_target = df[(df["month"] == self._m_plus_1_label) & (df[conf_col] < conf_threshold)].copy()
        if df_target.empty: return

        df_target["alert_main_category"], df_target["alert_sub_category"] = "Future Forecast Rules", "Low Forecast Confidence"
        df_target["element"], df_target["arrow"], df_target["alert_value"] = df_target[dim], "down", df_target[conf_col].round(2)

        df_target["alert_custom_message"] = self._format_alert_message(
            df_target,
            lambda x: f"Low Forecast Confidence – {x[dim]}: Forecast confidence is only "
                    f"{round(x[conf_col], 1)}% for SKUGroup {x[sku]}, "
                    f"in a category contributing {round(x[mkt_col], 1)}% of total projected revenue"
        )

        df_target["alert_info"] = df_target.apply(
            lambda x: str({"month": x["month"], "confidence": round(x[conf_col], 2), "market_share": round(x[mkt_col], 2)}),
            axis=1
        )

        self.alert_df = pd.concat(
            [self.alert_df, df_target[["alert_main_category", "alert_sub_category", sku, "alert_custom_message",
                                    "element", "arrow", "alert_info", "alert_value"]]],
            ignore_index=True
        )


    def rule_revenue_risk_key_category(self, drop_threshold=0.9):
        """Future Forecast → Revenue Risk in Key Category"""

        cfg, df, dim = self.config, self.df_fact.copy(), self.dimension_column
        date_col, rev_col, sku = (
            self._resolve_column(df, cfg["date_column"]),
            self._resolve_column(df, cfg["projected_revenue_column"]),
            self._resolve_column(df, cfg["sku_column"]),
        )

        df = df.sort_values([dim, date_col])
        df["prev_rev"], df["prev2_rev"] = df.groupby(dim)[rev_col].shift(1), df.groupby(dim)[rev_col].shift(2)
        df["ratio_1"], df["ratio_2"] = self.try_divide(df[rev_col], df["prev_rev"]), self.try_divide(df["prev_rev"], df["prev2_rev"])
        df["month"] = pd.to_datetime(df[date_col]).dt.strftime("%b’%y")

        df_target = df[(df["ratio_1"] < drop_threshold) & (df["ratio_2"] < drop_threshold) & (df["month"] == self._m_plus_1_label)].copy()
        if df_target.empty: return

        df_target["alert_main_category"], df_target["alert_sub_category"] = "Future Forecast Rules", "Revenue Risk in Key Category"
        df_target["element"], df_target["arrow"], df_target["alert_value"] = df_target[dim], "down", ((1 - df_target["ratio_1"]) * 100).round(2)

        df_target["alert_custom_message"] = self._format_alert_message(
            df_target,
            lambda x: f"Projected Revenue Risk – {x[dim]}: Projected revenue for {self._m_plus_1_label} "
                    f"({round(x[rev_col], 2)}) for SKUGroup {x[sku]} dropped "
                    f"{round((1 - x['ratio_1']) * 100, 1)}% vs. {self._m_label} and "
                    f"{round((1 - x['ratio_2']) * 100, 1)}% vs. {self._m_minus_1_label}"
        )

        df_target["alert_info"] = df_target.apply(
            lambda x: str({"month": x["month"], "drop%": round((1 - x["ratio_1"]) * 100, 2)}),
            axis=1
        )

        self.alert_df = pd.concat(
            [self.alert_df, df_target[["alert_main_category", "alert_sub_category", sku, "alert_custom_message",
                                    "element", "arrow", "alert_info", "alert_value"]]],
            ignore_index=True
        )

    def rule_revenue_confidence_mismatch(self, growth_threshold=1.1, conf_threshold=70.0):
        """Future Forecast → Revenue vs. Confidence Mismatch"""

        cfg, df, dim = self.config, self.df_fact.copy(), self.dimension_column
        date_col, rev_col, conf_col, sku = (
            self._resolve_column(df, cfg["date_column"]),
            self._resolve_column(df, cfg["projected_revenue_column"]),
            self._resolve_column(df, cfg["forecast_confidence_column"]),
            self._resolve_column(df, cfg["sku_column"]),
        )

        df = df.sort_values([dim, date_col])
        df["prev_rev"], df["growth_ratio"] = df.groupby(dim)[rev_col].shift(1), self.try_divide(df[rev_col], df.groupby(dim)[rev_col].shift(1))
        df["month"] = pd.to_datetime(df[date_col]).dt.strftime("%b’%y")

        df_target = df[(df["growth_ratio"] > growth_threshold) & (df["month"] == self._m_plus_1_label) & (df[conf_col] < conf_threshold)].copy()
        if df_target.empty: return

        df_target["alert_main_category"], df_target["alert_sub_category"] = "Future Forecast Rules", "Revenue vs. Confidence Mismatch"
        df_target["element"], df_target["arrow"], df_target["alert_value"] = df_target[dim], "up", ((df_target["growth_ratio"] - 1) * 100).round(2)

        df_target["alert_custom_message"] = self._format_alert_message(
            df_target,
            lambda x: f"Revenue vs Confidence Mismatch – {x[dim]}: Projected revenue grew "
                    f"{round((x['growth_ratio'] - 1) * 100, 1)}% MoM, but confidence score "
                    f"remains low at {round(x[conf_col], 1)}% for SKUGroup {x[sku]}, "
                    f"indicating a potential overestimation risk"
        )

        df_target["alert_info"] = df_target.apply(
            lambda x: str({"growth%": round((x["growth_ratio"] - 1) * 100, 2), "confidence": round(x[conf_col], 2)}),
            axis=1
        )

        self.alert_df = pd.concat(
            [self.alert_df, df_target[["alert_main_category", "alert_sub_category", sku, "alert_custom_message",
                                    "element", "arrow", "alert_info", "alert_value"]]],
            ignore_index=True
        )


    def rule_high_risk_volume_spike(self, hrv_threshold=25.0, increase_threshold=2.0, n=3):
        """Future Forecast → High-Risk Volume (HRV) Spike"""

        cfg, df, dim = self.config, self.df_fact.copy(), self.dimension_column
        date_col, hrv_col, sku = (
            self._resolve_column(df, cfg["date_column"]),
            self._resolve_column(df, cfg["hrv_column"]),
            self._resolve_column(df, cfg["sku_column"]),
        )

        df = df.sort_values([dim, date_col])
        df["prev_hrv"], df["prev2_hrv"] = df.groupby(dim)[hrv_col].shift(1), df.groupby(dim)[hrv_col].shift(2)
        df["month"] = pd.to_datetime(df[date_col]).dt.strftime("%b’%y")

        df_target = df[(df[hrv_col] > hrv_threshold) & (df["month"] == self._m_plus_1_label)].copy()
        if df_target.empty: return

        df_target["alert_main_category"], df_target["alert_sub_category"] = "Future Forecast Rules", "High Risk Volume (HRV) Spike"
        df_target["element"], df_target["arrow"], df_target["alert_value"] = df_target[dim], "up", df_target[hrv_col].round(2)

        df_target["alert_custom_message"] = self._format_alert_message(
            df_target,
            lambda x: f"High-Risk SKU Volume Share Spike – {x[dim]}: High-Risk volume for SKUGroup {x[sku]} "
                    f"increased to {round(x[hrv_col], 1)}% in {self._m_plus_1_label} from "
                    f"{round(x['prev_hrv'], 1)}% in {self._m_label} and "
                    f"{round(x['prev2_hrv'], 1)}% in {self._m_minus_1_label}"
        )

        df_target["alert_info"] = df_target.apply(
            lambda x: str({"month": x["month"], "hrv": round(x[hrv_col], 2)}),
            axis=1
        )

        self.alert_df = pd.concat(
            [self.alert_df, df_target[["alert_main_category", "alert_sub_category", sku, "alert_custom_message",
                                    "element", "arrow", "alert_info", "alert_value"]]],
            ignore_index=True
        )


    def rule_demand_planning_risk(self, hrv_threshold=25.0, revenue_drop_threshold=0.9, conf_threshold=75.0):
        """Future Forecast → Demand Planning Risk"""

        cfg, df, dim = self.config, self.df_fact.copy(), self.dimension_column
        date_col, rev_col, hrv_col, conf_col, sku = (
            self._resolve_column(df, cfg["date_column"]),
            self._resolve_column(df, cfg["projected_revenue_column"]),
            self._resolve_column(df, cfg["hrv_column"]),
            self._resolve_column(df, cfg["forecast_confidence_column"]),
            self._resolve_column(df, cfg["sku_column"]),
        )

        df = df.sort_values([dim, date_col])
        df["prev_rev"], df["revenue_ratio"] = df.groupby(dim)[rev_col].shift(1), self.try_divide(df[rev_col], df.groupby(dim)[rev_col].shift(1))
        df["month"] = pd.to_datetime(df[date_col]).dt.strftime("%b’%y")

        df_target = df[(df["month"] == self._m_plus_1_label) & (df[hrv_col] > hrv_threshold) & (df["revenue_ratio"] < revenue_drop_threshold) & (df[conf_col] < conf_threshold)].copy()
        if df_target.empty: return

        df_target["alert_main_category"], df_target["alert_sub_category"] = "Future Forecast Rules", "Demand Planning Risk"
        df_target["element"], df_target["arrow"], df_target["alert_value"] = df_target[dim], "down", ((1 - df_target["revenue_ratio"]) * 100).round(2)

        df_target["alert_custom_message"] = self._format_alert_message(
            df_target,
            lambda x: f"Demand Planning Risk – {x[dim]}: Low confidence ({round(x[conf_col], 1)}%) for SKUGroup {x[sku]}, "
                    f"Revenue drop ({round((1 - x['revenue_ratio']) * 100, 1)}%) and "
                    f"High-Risk SKU volume Share ({round(x[hrv_col], 1)}%) suggest elevated planning risk "
                    f"for {self._m_plus_1_label}"
        )

        df_target["alert_info"] = df_target.apply(
            lambda x: str({"month": x["month"], "HRV": round(x[hrv_col], 2), "Confidence": round(x[conf_col], 2)}),
            axis=1
        )

        self.alert_df = pd.concat(
            [self.alert_df, df_target[["alert_main_category", "alert_sub_category", sku, "alert_custom_message",
                                    "element", "arrow", "alert_info", "alert_value"]]],
            ignore_index=True
        )


    # ----------------------------
    # Orchestrator
    # ----------------------------
    def get_rules(self):
        """Execute all rules and return DataFrame of alerts"""
        self.logger.info("Running all rules (pandas version)")
        # Past
        self.rule_severe_accuracy_drop()
        self.rule_chronic_low_accuracy()
        self.rule_bias_skew_overforecasting()
        self.rule_bias_skew_underforecasting()
        self.rule_sudden_accuracy_volatility()
        # Future
        self.rule_low_forecast_confidence_key_category()
        self.rule_revenue_risk_key_category()
        self.rule_revenue_confidence_mismatch()
        self.rule_high_risk_volume_spike()
        self.rule_demand_planning_risk()
        self.logger.info(f"✅ Completed all rules. Total alerts: {len(self.alert_df)}")
        if "alert_value" in self.alert_df.columns:
            self.alert_df["alert_value"] = pd.to_numeric(self.alert_df["alert_value"], errors="coerce").astype(float)
        return self.alert_df


# COMMAND ----------

def rank_alerts_by_severity(df, logger):
    """
    Rank and filter alerts by severity:
        - Max 5 Past Performance Alerts per dimension
        - Max 5 Future Forecast Rules per dimension
        - Max 10 total alerts per dimension
    """

    try:
        logger.info("Running rank_alerts_by_severity (per-dimension strict 5+5 version)")

        # --------------------------------------------------
        # Step 1: Assign severity label
        # --------------------------------------------------
        df = df.withColumn(
            "severity_label",
            F.when(F.col("alert_sub_category") == "Severe Accuracy Drop", "critical")
            .when(F.col("alert_sub_category") == "Chronic Low Accuracy", "high")
            .when(F.col("alert_sub_category").like("Bias Skew%"), "high")
            .when(F.col("alert_sub_category") == "Sudden Accuracy Volatility", "moderate")
            .when(F.col("alert_sub_category") == "Low Forecast Confidence", "high")
            .when(F.col("alert_sub_category") == "Revenue Risk in Key Category", "high")
            .when(F.col("alert_sub_category") == "Revenue vs. Confidence Mismatch", "moderate")
            .when(F.col("alert_sub_category") == "High Risk Volume (HRV) Spike", "moderate")
            .when(F.col("alert_sub_category") == "Demand Planning Risk", "critical")
            .otherwise("low")
        )

        # --------------------------------------------------
        # Step 2: Severity numeric value
        # --------------------------------------------------
        df = df.withColumn(
            "severity_value",
            F.when(F.col("severity_label") == "critical", 10)
            .when(F.col("severity_label") == "high", 8)
            .when(F.col("severity_label") == "moderate", 5)
            .otherwise(3)
        )

        # --------------------------------------------------
        # Step 3: Ranking metric
        # --------------------------------------------------
        df = df.withColumn(
            "ranking_metric",
            F.when(F.col("alert_sub_category") == "Severe Accuracy Drop", F.abs(F.col("alert_value")))
            .when(F.col("alert_sub_category") == "Chronic Low Accuracy", -F.col("alert_value"))
            .when(F.col("alert_sub_category") == "Bias Skew – Over Forecasting", F.col("alert_value"))
            .when(F.col("alert_sub_category") == "Bias Skew – Under Forecasting", -F.col("alert_value"))
            .when(F.col("alert_sub_category") == "Sudden Accuracy Volatility", F.col("alert_value"))
            .when(F.col("alert_sub_category") == "Low Forecast Confidence", -F.col("alert_value"))
            .when(F.col("alert_sub_category") == "Revenue Risk in Key Category", -F.col("alert_value"))
            .when(F.col("alert_sub_category") == "Revenue vs. Confidence Mismatch", -F.col("alert_value"))
            .when(F.col("alert_sub_category") == "High Risk Volume (HRV) Spike", F.col("alert_value"))
            .when(F.col("alert_sub_category") == "Demand Planning Risk", -F.col("alert_value"))
            .otherwise(F.lit(0))
        )

        # --------------------------------------------------
        # Step 4: Keep top 1 per (main_category, sub_category, element)
        # --------------------------------------------------
        w_rule = (
            Window.partitionBy("dimension","alert_main_category")
            .orderBy(F.desc("severity_value"), F.desc("ranking_metric"))
        )
        df = df.withColumn("rule_rank", F.row_number().over(w_rule))
        df = df.filter(F.col("rule_rank") <= 5)
        w_rule2 = (
            Window.partitionBy("dimension","alert_main_category","alert_sub_category")
            .orderBy(F.desc("severity_value"), F.desc("ranking_metric"))
        )
        df = df.withColumn("rule_rank2", F.row_number().over(w_rule2))
        df = df.filter(F.col("rule_rank2") == 1)
        return df.select("alert_main_category", "alert_sub_category", "dimension", "element", "arrow", "SKUGroup","alert_custom_message", "alert_info", "alert_value")
    except Exception as e:
        logger.error(f"❌ Error in rank_alerts_by_severity: {str(e)}")
        raise

# COMMAND ----------

class BookmarkManagerException(Exception):
    """Custom exception for Bookmark Manager"""
    pass


class BookmarkManager:
    """
    Manages bookmarking of folder-level checkpoints using a Delta Table stored in ADLS Volumes.
    """

    def __init__(self,
                 spark: SparkSession,
                 bookmark_path: str,
                 logger):

        self.spark = spark
        self.bookmark_path = bookmark_path.rstrip("/")
        self.logger = logger
        self.dbutils = DBUtils(self.spark)

        try:
            self._ensure_bookmark_table()
            self.logger.info("BookmarkManager initialized successfully.")
        except Exception as e:
            self.logger.error("Failed to initialize BookmarkManager")
            self.logger.error(traceback.format_exc())
            raise BookmarkManagerException(f"Initialization Error: {str(e)}")

    # ----------------------------------------------------------------------
    # INTERNAL METHOD
    # ----------------------------------------------------------------------
    def _ensure_bookmark_table(self):
        """Checks if Delta bookmark table exists, otherwise creates it."""

        try:
            is_exist = False
            try:
                df = self.spark.read.format("delta").load(self.bookmark_path)
                df_count = df.count()
                is_exist = True
            except Exception as e:
                pass
            if is_exist:
                self.logger.debug(f"Bookmark delta table already exists at: {self.bookmark_path}")
                return

            self.logger.info(
                f"Bookmark table not found at {self.bookmark_path}. Creating new one...")

            empty_df = self.spark.createDataFrame(
                [],
                "folder_name STRING, bookmark_timestamp TIMESTAMP"
            )

            empty_df.write.format("delta").mode("overwrite").save(self.bookmark_path)

            self.logger.info("Bookmark delta table created successfully.")

        except Exception as e:
            raise BookmarkManagerException(
                f"Error while ensuring bookmark table existence: {str(e)}"
            )

    # ----------------------------------------------------------------------
    def list_folders(self, base_path: str) -> List[str]:
        """
        Lists all folders at the given path using DBUtils (works with Spark Connect & UC Volumes).
        """

        try:
            base_path = base_path.rstrip("/")
            self.logger.debug(f"Listing folders under: {base_path}")

            items = self.dbutils.fs.ls(base_path)

            folders = sorted([
                os.path.basename(item.path.rstrip("/"))
                for item in items
                if item.isDir()
            ])

            self.logger.info(f"Folders found: {folders}")
            return folders

        except Exception as e:
            self.logger.error("Unable to list folders.")
            self.logger.error(traceback.format_exc())
            raise BookmarkManagerException(f"Error reading folders from volume: {str(e)}")

    # ----------------------------------------------------------------------
    def get_bookmarked_folders(self) -> List[str]:
        """
        Reads the bookmark delta table and returns already bookmarked folder names.
        """
        try:
            df = self.spark.read.format("delta").load(self.bookmark_path)
            bookmarked = [row["folder_name"] for row in df.collect()]

            self.logger.debug(f"Bookmarked folders: {bookmarked}")
            return bookmarked

        except Exception as e:
            raise BookmarkManagerException(f"Error reading bookmark table: {str(e)}")

    # ----------------------------------------------------------------------
    def get_unbookmarked_folders(self, folders: List[str]) -> List[str]:
        """
        Returns folders not already in the bookmark delta table.
        """

        try:
            bookmarked = set(self.get_bookmarked_folders())
            unbookmarked = sorted([f for f in folders if f not in bookmarked])

            self.logger.info(f"Unbookmarked folders: {unbookmarked}")
            return unbookmarked

        except Exception as e:
            raise BookmarkManagerException(
                f"Error filtering unbookmarked folders: {str(e)}")

    # ----------------------------------------------------------------------
    def add_bookmarks(self, new_folders: List[str]) -> bool:
        """
        Inserts new rows into the bookmark delta table.
        """
        try:
            if not new_folders:
                self.logger.info("No new folders to bookmark.")
                return True

            self.logger.info(f"Adding bookmarks for folders: {new_folders}")

            df = self.spark.createDataFrame(
                [(f, None) for f in new_folders],
                "folder_name STRING, bookmark_timestamp TIMESTAMP"
            ).withColumn("bookmark_timestamp", F.current_timestamp())

            df.write.format("delta").mode("append").save(self.bookmark_path)

            self.logger.info("Bookmarking successful.")
            return True

        except Exception as e:
            self.logger.error("Failed to add bookmarks.")
            self.logger.error(traceback.format_exc())
            raise BookmarkManagerException(f"Error adding bookmarks: {str(e)}")

    # ----------------------------------------------------------------------
    def get_latest_bookmark(self) -> Optional[str]:
        """
        Returns the latest (max) bookmarked folder based on lexicographical sorting.
        Useful for date-based folder structures like '20250101'.
        """

        try:
            df = self.spark.read.format("delta").load(self.bookmark_path)

            if df.count() == 0:
                self.logger.info("Bookmark table empty. No latest bookmark.")
                return None

            latest_row = df.orderBy(F.col("folder_name").desc()).limit(1).collect()

            latest_value = latest_row[0]["folder_name"] if latest_row else None
            self.logger.info(f"Latest bookmarked folder: {latest_value}")

            return latest_value

        except Exception as e:
            self.logger.error("Error fetching latest bookmark.")
            self.logger.error(traceback.format_exc())
            raise BookmarkManagerException(f"Error getting latest bookmark: {str(e)}")

    # ----------------------------------------------------------------------
    def refresh_bookmark_table(self) -> DataFrame:
        """Returns bookmark table for debugging."""
        try:
            df = self.spark.read.format("delta").load(self.bookmark_path)
            df.show(truncate=False)
            return df
        except Exception as e:
            raise BookmarkManagerException(
                f"Error refreshing bookmark table: {str(e)}")

# COMMAND ----------

def write_daily_snapshots(df, partition_column, path, logger):
    """
    Creates daily snapshot folders based on unique date values in a partition column.
    
    Args:
        df (DataFrame): Input PySpark DataFrame
        partition_column (str): Column name containing date or timestamp values
        path (str): Base path to write snapshots
        
    Output:
        Writes files to folders like: <path>_snap/20251204/
    """
    try:
        # Step 1: Convert partition column to a proper date
        try:
            df = df.withColumn("date_partition", F.to_date(F.col(partition_column)))
        except Exception as e:
            logger.error(f"Failed to convert partition column '{partition_column}' to date: {e}")
            raise RuntimeError(f"Error in date conversion for column '{partition_column}': {e}")

        # Step 2: Get list of unique dates
        try:
            date_list = [row["date_partition"] for row in df.select("date_partition").distinct().collect()]
        except Exception as e:
            logger.error(f"Failed to get unique dates from column '{partition_column}': {e}")
            raise RuntimeError(f"Error collecting unique dates from '{partition_column}': {e}")

        # Step 3: Loop through each date value and write snapshot
        for date_val in date_list:
            try:
                date_str = date_val.strftime("%Y%m%d")  # Format like 20251204
                snapshot_path = f"{path}/{date_str}"
                logger.info(f"Writing snapshot for date {date_str} to: {snapshot_path}", date=date_str, snapshot_path=snapshot_path)
                
                df_filtered = df.filter(F.col("date_partition") == date_val)
                
                try:
                    count = df_filtered.count()
                except Exception as e:
                    logger.error(f"Failed to count records for date {date_str}: {e}")
                    raise RuntimeError(f"Error counting records for date {date_str}: {e}")

                logger.info(f"Snapshot record count for {date_str}: {count}", date=date_str)
                try:
                    df_filtered.write.mode("append").format("delta").save(snapshot_path)
                except Exception as e:
                    logger.error(f"Failed to write snapshot for date {date_str} to {snapshot_path}: {e}")
                    raise RuntimeError(f"Error writing snapshot for date {date_str} to {snapshot_path}: {e}")

                logger.info(f"Snapshot write completed for {date_str}", date=date_str, snapshot_path=snapshot_path)
            except Exception as e:
                logger.error(f"Snapshot processing failed for date {date_val}: {e}")
                raise RuntimeError(f"Snapshot processing failed for date {date_val}: {e}")

    except Exception as e:
        logger.error(f"write_daily_snapshots failed: {e}")
        raise RuntimeError(f"write_daily_snapshots failed: {e}")

# COMMAND ----------

class PivotUnpivotError(Exception):
    """Custom exception for pivot/unpivot failures."""
    pass


# ============================================================
# Helper Validators
# ============================================================

def _validate_df(df: DataFrame):
    if df is None:
        raise PivotUnpivotError("Input DataFrame is None")
    if not isinstance(df, DataFrame):
        raise PivotUnpivotError("Input must be a pyspark.sql.DataFrame")


def _validate_columns(df: DataFrame, cols: Iterable[str]):
    missing = [c for c in cols if c not in df.columns]
    if missing:
        raise PivotUnpivotError(f"Columns not found in DataFrame: {missing}")


# ============================================================
# UNPIVOT FUNCTION
# ============================================================

def unpivot_df(
    df: DataFrame,
    *,
    logger: logging.Logger,
    patterns: Optional[List[Dict[str, Any]]] = None,
    infer_from_suffixes: Optional[List[str]] = None,
    keep_columns: Optional[List[str]] = None,
    exploded_col_name: str = "exploded",
    dropna: bool = False
) -> DataFrame:
    """
    Generic unpivot for any DataFrame.
    Supports:
      - Explicit patterns: [{"base": "Loc", "measures": ["KG","CTR"], "prefix": False}]
      - Automatic suffix-based inference: infer_from_suffixes=["_KG","_CTR","_CRT"]
      - Preserves rows via explode_outer
      - Logs every major step
    """

    _validate_df(df)
    logger.debug("Starting UNPIVOT")

    cols = df.columns
    final_patterns: List[Dict[str, Any]] = []

    # ------------------------------------------------------------
    # 1. Pattern construction
    # ------------------------------------------------------------
    if patterns:
        for p in patterns:
            if "base" not in p or "measures" not in p:
                raise PivotUnpivotError("Each pattern must contain 'base' and 'measures'.")
            final_patterns.append({
                "base": p["base"],
                "measures": p["measures"],
                "prefix": p.get("prefix", False)
            })
        logger.debug(f"Using explicit unpivot patterns: {final_patterns}")

    else:
        # Auto detect based on suffixes
        if not infer_from_suffixes:
            raise PivotUnpivotError("Must supply 'patterns' OR 'infer_from_suffixes'.")

        suffixes = infer_from_suffixes
        detected = {}
        for c in cols:
            for s in suffixes:
                if c.endswith(s):
                    base = c[: -len(s)]
                    detected.setdefault(base, set()).add(s.replace("_", ""))

        for base, measures in detected.items():
            final_patterns.append({
                "base": base,
                "measures": list(measures),
                "prefix": False
            })

        logger.debug(f"Inferred unpivot patterns: {final_patterns}")

    # ------------------------------------------------------------
    # 2. Determine columns to keep
    # ------------------------------------------------------------
    unpivot_colset = {
        f"{p['base']}_{m}" for p in final_patterns for m in p["measures"]
    }

    if keep_columns:
        _validate_columns(df, keep_columns)
    else:
        keep_columns = [c for c in cols if c not in unpivot_colset]

    logger.debug(f"KEEP columns: {keep_columns}")

    # ------------------------------------------------------------
    # 3. Build unpivot struct array
    # ------------------------------------------------------------
    structs = []
    for p in final_patterns:
        base = p["base"]
        measures = p["measures"]
        prefix = p["prefix"]

        for m in measures:
            colname = f"{m}_{base}" if prefix else f"{base}_{m}"

            if colname in cols:
                structs.append(
                    F.struct(
                        F.lit(base).alias("UnpivotKey"),
                        F.lit(m).alias("Measure"),
                        F.col(colname).alias("Value")
                    )
                )
            else:
                # Missing column => insert null to prevent row loss
                logger.debug(f"Missing column detected for unpivot: {colname}")
                structs.append(
                    F.struct(
                        F.lit(base).alias("UnpivotKey"),
                        F.lit(m).alias("Measure"),
                        F.lit(None).alias("Value")
                    )
                )

    if not structs:
        raise PivotUnpivotError("No valid unpivot expressions created.")

    df2 = df.withColumn("unpivot_array", F.array(*structs))
    df2 = df2.withColumn(exploded_col_name, F.explode_outer("unpivot_array"))

    # ------------------------------------------------------------
    # 4. Project final output
    # ------------------------------------------------------------
    result = df2.select(
        *[F.col(c) for c in keep_columns],
        F.col(f"{exploded_col_name}.UnpivotKey").alias("UnpivotKey"),
        F.col(f"{exploded_col_name}.Measure").alias("Measure"),
        F.col(f"{exploded_col_name}.Value").alias("Value"),
    )

    if dropna:
        result = result.filter(F.col("Value").isNotNull())

    logger.debug("UNPIVOT completed successfully.")
    return result


# ============================================================
# PIVOT FUNCTION (Supports multi-level pivot)
# ============================================================

def pivot_df(
    df: DataFrame,
    *,
    index_cols: List[str],
    logger: logging.Logger,
    pivot_cols: Optional[List[str]] = None,
    value_col: str = "Value",
    agg_func: str = "sum",
    pivot_levels: Optional[List[List[str]]] = None,
    fill_value: Optional[Any] = None
) -> DataFrame:
    """
    Generic PIVOT with:
     ✔ Multi-level pivoting via pivot_levels = [["Region"], ["Category"], ["Subcat"]]
     ✔ Auto melt wide → long pivot
     ✔ Full logging
     ✔ Custom aggregation
    """

    _validate_df(df)
    _validate_columns(df, index_cols + [value_col])
    logger.debug("Starting PIVOT")

    allowed = {"sum", "avg", "max", "min", "count"}
    if agg_func not in allowed:
        raise PivotUnpivotError(f"Invalid agg_func '{agg_func}'. Allowed: {allowed}")

    agg = {
        "sum": F.sum,
        "avg": F.avg,
        "max": F.max,
        "min": F.min,
        "count": F.count
    }[agg_func]

    # ------------------------------------------------------------
    # MULTI-LEVEL PIVOT LOGIC
    # ------------------------------------------------------------
    if pivot_levels:
        current = df
        for level_idx, level in enumerate(pivot_levels):
            _validate_columns(df, level)

            # Build combined pivot key if >1 columns
            if len(level) > 1:
                key = f"__pivot_key_{level_idx}__"
                current = current.withColumn(
                    key,
                    F.concat_ws(":::", *[F.col(c).cast("string") for c in level])
                )
                pivot_col = key
            else:
                pivot_col = level[0]

            logger.debug(f"Pivoting LEVEL {level_idx} on column {pivot_col}")

            current = (
                current.groupBy(*index_cols)
                       .pivot(pivot_col)
                       .agg(agg(F.col(value_col)))
            )

            if fill_value is not None:
                current = current.fillna(fill_value)

        logger.debug("Multi-level pivot completed.")
        return current

    # ------------------------------------------------------------
    # Single-level pivot logic
    # ------------------------------------------------------------
    if not pivot_cols:
        raise PivotUnpivotError("pivot_cols must be supplied for single-level pivots.")

    # CASE 1: Already long format
    if len(pivot_cols) == 1 and pivot_cols[0] in df.columns:
        pivot_col = pivot_cols[0]
        logger.debug(f"Pivoting long-format DF on column: {pivot_col}")

        out = (
            df.groupBy(*index_cols)
              .pivot(pivot_col)
              .agg(agg(F.col(value_col)))
        )
        if fill_value is not None:
            out = out.fillna(fill_value)
        return out

    # CASE 2: Wide format → need to melt → pivot
    logger.debug("Melting wide columns for pivot.")

    _validate_columns(df, pivot_cols)

    arr = F.array(
        *[F.struct(F.lit(c).alias("pivot_key"), F.col(c).alias("pivot_value")) for c in pivot_cols]
    )

    long_df = (
        df.withColumn("pivot_struct", arr)
          .withColumn("expl", F.explode_outer("pivot_struct"))
          .select(
              *[F.col(c) for c in index_cols],
              F.col("expl.pivot_key").alias("pivot_key"),
              F.col("expl.pivot_value").alias(value_col)
          )
    )

    out = (
        long_df.groupBy(*index_cols)
               .pivot("pivot_key")
               .agg(agg(F.col(value_col)))
    )

    if fill_value is not None:
        out = out.fillna(fill_value)

    logger.debug("Single-level pivot completed.")
    return out

# COMMAND ----------

class ForecastAlertError(Exception):
    """Custom exception for forecast alert calculation issues."""
    pass


def calculate_forecast_alerts(
    df: pd.DataFrame,
    column_map: Dict[str, str],
    threshold: float = 25.0,
    logger: Optional[object] = None
) -> pd.DataFrame:
    """
    Calculate two forecast alerts on SKUGroup x SalesMonth level using pandas.
    """

    try:
        # -----------------------------------------------------------
        # Validate input mapping
        # -----------------------------------------------------------
        required_keys = {"forecast", "skugroup", "salesmonth"}
        if not required_keys.issubset(column_map):
            raise ForecastAlertError(f"column_map must contain keys: {required_keys}")

        fcol = column_map["forecast"]
        sku_col = column_map["skugroup"]
        sm_col = column_map["salesmonth"]

        for c in (fcol, sku_col, sm_col):
            if c not in df.columns:
                raise ForecastAlertError(f"Required column '{c}' not found in dataframe")

        # -----------------------------------------------------------
        # Prep dataframe
        # -----------------------------------------------------------
        working = df[[sku_col, sm_col, fcol]].copy()

        # Convert SalesMonth to datetime
        working[sm_col] = pd.to_datetime(working[sm_col], errors="coerce")
        if working[sm_col].isna().all():
            raise ForecastAlertError(f"All values in '{sm_col}' could not be parsed to dates")

        # Convert forecast column to float (prevents Decimal errors)
        working[fcol] = pd.to_numeric(working[fcol], errors="coerce").astype(float)

        # Convert month to Period
        working["sales_period"] = working[sm_col].dt.to_period("M")

        # -----------------------------------------------------------
        # Aggregate to SKUGroup × Month
        # -----------------------------------------------------------
        agg = (
            working.groupby([sku_col, "sales_period"], observed=True, dropna=True, as_index=False)[fcol]
            .sum()
            .rename(columns={fcol: "forecast_sum"})
        )

        pivot = agg.set_index([sku_col, "sales_period"])["forecast_sum"]

        # -----------------------------------------------------------
        # Current month M (system date)
        # -----------------------------------------------------------
        M = pd.Timestamp.today().to_period("M")

        future_months = [M + i for i in range(2, 10)]   # M+2 .. M+9
        past_months   = [M + i for i in range(2, 13)]   # M+2 .. M+12

        output_rows = []

        def get_forecast(sku, period):
            try:
                return pivot.loc[(sku, period)]
            except KeyError:
                return np.nan

        sku_values = agg[sku_col].unique()

        # -----------------------------------------------------------
        # 🔵 ALERT 1 — FUTURE FORECAST RULES (Option B)
        # -----------------------------------------------------------
        for sku in sku_values:
            sku_periods = set(agg.loc[agg[sku_col] == sku, "sales_period"])

            for t in future_months:

                if t not in sku_periods:
                    continue

                # OPTION B: use available forward months
                candidate_months = [t + 1, t + 2, t + 3]
                forward_vals = [get_forecast(sku, m) for m in candidate_months if m in sku_periods]

                if len(forward_vals) == 0:
                    continue

                curr = get_forecast(sku, t)
                f_avg = float(np.mean(forward_vals))

                if f_avg == 0:
                    deviation = float("inf") if curr != 0 else 0.0
                else:
                    deviation = abs(curr - f_avg) / f_avg * 100

                if deviation > threshold:

                    # New date format: Jun'26
                    t_fmt = t.strftime("%b") + "'" + t.strftime("%y")

                    alert_info = {
                        "month": t_fmt,
                        "current_forecast": float(curr),
                        "comparison_average": float(f_avg),
                        "num_forward_months_used": len(forward_vals),
                        "deviation_percent": float(round(deviation, 2)),
                        "threshold": threshold,
                    }

                    alert_msg = (
                        f"SKU group {sku}: Forecast for {t_fmt} deviates by "
                        f"{round(deviation, 1)}% from the average of the next {len(forward_vals)} months "
                        f"(current: {round(curr,2)}, avg: {round(f_avg,2)})."
                    )

                    output_rows.append({
                        "alert_main_category": "Future Forecast Rules",
                        "alert_sub_category": "Future Forecast Deviation",
                        "SKUGroup": sku,
                        "alert_custom_message": alert_msg,
                        "arrow": "down",
                        "alert_info": alert_info,
                        "alert_value": round(deviation, 2)
                    })

        # -----------------------------------------------------------
        # 🔵 ALERT 2 — PAST PERFORMANCE ALERTS
        # -----------------------------------------------------------
        for sku in sku_values:
            sku_periods = set(agg.loc[agg[sku_col] == sku, "sales_period"])

            for t in past_months:

                if t not in sku_periods:
                    continue

                prior_months = [t - 1, t - 2, t - 3]
                prior_vals = [get_forecast(sku, m) for m in prior_months]

                if any(pd.isna(v) for v in prior_vals):
                    continue

                curr = get_forecast(sku, t)
                p_avg = float(np.mean(prior_vals))

                if p_avg == 0:
                    deviation = float("inf") if curr != 0 else 0.0
                else:
                    deviation = abs(curr - p_avg) / p_avg * 100

                if deviation > threshold:

                    t_fmt = t.strftime("%b") + "'" + t.strftime("%y")

                    alert_info = {
                        "month": t_fmt,
                        "current_forecast": float(curr),
                        "comparison_average": float(p_avg),
                        "num_prior_months_used": len(prior_vals),
                        "deviation_percent": float(round(deviation, 2)),
                        "threshold": threshold,
                    }

                    alert_msg = (
                        f"SKU group {sku}: Forecast for {t_fmt} deviates by "
                        f"{round(deviation, 1)}% from the 3-month prior average "
                        f"(current: {round(curr,2)}, avg: {round(p_avg,2)})."
                    )

                    output_rows.append({
                        "alert_main_category": "Future Forecast Rules",
                        "alert_sub_category": "Historical Forecast Deviation",
                        "SKUGroup": sku,
                        "alert_custom_message": alert_msg,
                        "arrow": "down",
                        "alert_info": alert_info,
                        "alert_value": round(deviation, 2)
                    })

        return pd.DataFrame(output_rows)

    except Exception as e:
        raise ForecastAlertError(f"Unexpected error while calculating alerts: {e}") from e