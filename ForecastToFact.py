# Databricks notebook source
# MAGIC %run ./utility_classes

# COMMAND ----------

dbutils.widgets.text("forecast_config_path", "configs/forecast_config.yaml", "Path of Forecast Config YAML File")
dbutils.widgets.text("scopeName", "AzureKeyVaultScope", "Azure Vault Secret Key Scope")
dbutils.widgets.text("raw_layer_path", "/Volumes/amf_dwh/data_schema/raw_external", "Raw Layer path")
dbutils.widgets.text("engineered_layer_path", "/Volumes/amf_dwh/data_schema/engineered_external", "Engineered Layer path")
dbutils.widgets.text("models_layer_path", "/Volumes/amf_dwh/data_schema/models_external", "Models Layer path")

# COMMAND ----------

forecast_config_path = dbutils.widgets.get("forecast_config_path")
scopeName = dbutils.widgets.get("scopeName")
raw_layer_path = dbutils.widgets.get("raw_layer_path")
raw_layer_path = raw_layer_path[:-1] if raw_layer_path.endswith("/") else raw_layer_path
engineered_layer_path = dbutils.widgets.get("engineered_layer_path")
engineered_layer_path = engineered_layer_path[:-1] if engineered_layer_path.endswith("/") else engineered_layer_path
models_layer_path = dbutils.widgets.get("models_layer_path")
models_layer_path = models_layer_path[:-1] if models_layer_path.endswith("/") else models_layer_path
log_table_path = models_layer_path + '/' + 'log_table'
bookmark_path = models_layer_path + '/' + 'bookmark'

# COMMAND ----------

def get_absolute_path(path):
    path_list = path.split(":")
    if path_list[0].lower().strip() == "bronze":
        return raw_layer_path + "/" + path_list[1].strip()
    elif path_list[0].lower().strip() == "silver":
        return engineered_layer_path + "/" + path_list[1].strip()
    elif path_list[0].lower().strip() == "gold":
        return models_layer_path + "/" + path_list[1].strip()
    else:
        raise Exception("Invalid path provided")

# COMMAND ----------

ClientId=dbutils.secrets.get(scope = scopeName, key = "AMFSQLClientId")
ClientApplicationSecret=dbutils.secrets.get(scope = scopeName, key = "AMFSQLClientSecret")
TenantId=dbutils.secrets.get(scope = scopeName, key = "AMFTenantId")
Hostname=dbutils.secrets.get(scope = scopeName, key = "AMFAzureSQLServer")
Database=dbutils.secrets.get(scope = scopeName, key = "AMFAzureSQLDatabase")

# COMMAND ----------

from typing import List, Optional, Dict
from datetime import datetime, date
import re

from pyspark.sql import SparkSession, DataFrame, Row
from pyspark.sql import functions as F
from pyspark.sql import types as T

# -------------------------
# Custom exceptions
# -------------------------
class ForecastDataError(Exception):
    pass

class ForecastProcessingError(Exception):
    pass

# -------------------------
# Helpers
# -------------------------
def normalize_is_active_expr(col_name: str):
    """
    Return a Column expression that maps various IsActive representations to 1/0/NULL:
      - "1","active","true" -> 1
      - "0","inactive","false" -> 0
      - numeric strings -> int if valid
      - else -> NULL
    Operates on lowercased/trimmed string to avoid invalid numeric casts.
    """
    c = F.lower(F.trim(F.coalesce(F.col(col_name).cast("string"), F.lit(""))))
    return (
        F.when(c.isin("1", "active", "true"), F.lit(1))
         .when(c.isin("0", "inactive", "false"), F.lit(0))
         # numeric strings (safe): use regexp to ensure fully numeric before cast
         .when(F.regexp_replace(c, r'[^0-9]', '') == c, F.col(col_name).cast("int"))
         .otherwise(F.lit(None))
    )

def escape_like_literal(s: str) -> str:
    """Escape special characters if you later use pattern-like operations (kept for reference)."""
    if s is None:
        return ""
    return re.escape(s)

# -------------------------
# FactForecastLoader
# -------------------------
class FactForecastLoader:
    """
    Fixed & hardened FactForecastLoader class.

    Usage:
      loader = FactForecastLoader(spark, logger, run_date="2025-08-01", exclude_skus=[...], exclude_patterns=[...])
      final = loader.run(df_ml, sku_seg, fact_sales_monthly, sku_attr, dim_wh, dim_sku, dim_channel, dim_reason, fact_forecast_prev)
    """

    def __init__(
        self,
        spark: SparkSession,
        logger,
        run_date: str,
        exclude_skus: Optional[List[str]] = None,
        exclude_patterns: Optional[List[str]] = None,
    ):
        self.spark = spark
        self.logger = logger
        # normalize None -> empty lists for safe .isin / contains usage
        self.exclude_skus = exclude_skus or []
        self.exclude_patterns = exclude_patterns or []

        try:
            # store run_date as string and parsed date
            self.run_date = run_date
            self.run_date_dt = datetime.strptime(run_date, "%Y-%m-%d").date()
        except Exception as e:
            raise ForecastDataError(f"Invalid run_date format (expected YYYY-MM-DD): {run_date}") from e

        # final type map for casting missing columns (SQL target-friendly)
        self.type_map = {
            "FactForecastId": "bigint",
            "FirstDateOfMonth": "date",
            "SKUGroupId": "int",
            "WarehouseId": "int",
            "ChannelGroupId": "int",
            "IsForecastable": "int",
            "MachineForecast": "double",
            "OverrideForecast": "double",
            "LastForecastRunTs": "date",
            "LastUpdatedTs": "timestamp",
            "ReasonCodeId": "int",
            "Comments": "string",
            "UserName": "string",
            "IsSKUDiscontinued": "int",
            "IsFromMLModel": "boolean"
        }

    # -------------------------
    # Validation
    # -------------------------
    def _validate_sources(self, **sources: Dict[str, Optional[DataFrame]]):
        for name, df in sources.items():
            if df is None:
                raise ForecastDataError(f"Missing required dataframe: {name}")
            if not isinstance(df, DataFrame):
                raise ForecastDataError(f"Invalid type for source {name}, expected pyspark.sql.DataFrame")

    # -------------------------
    # Warehouse join by Branch -> WarehouseName (text join)
    # -------------------------
    def join_warehouse(self, df_ml: DataFrame, dim_wh: DataFrame) -> DataFrame:
        """
        Join ML Branch -> dim_warehouse.WarehouseName (case-insensitive, trimmed).
        Adds WarehouseId to ML DF and leaves WarehouseId = -1 when no match.
        """
        self.logger.info("Joining warehouse: Branch -> WarehouseName (case-insensitive)")

        # Normalize key columns for matching
        df = df_ml.withColumn("branch_norm", F.lower(F.trim(F.coalesce(F.col("Branch").cast("string"), F.lit("")))))
        wh = dim_wh.withColumn("wh_name_norm", F.lower(F.trim(F.coalesce(F.col("WarehouseName").cast("string"), F.lit(""))))) \
                   .select("wh_name_norm", "WarehouseId", "WarehouseName")

        df_joined = df.join(wh, df["branch_norm"] == wh["wh_name_norm"], how="left") \
                      .drop("branch_norm", "wh_name_norm")

        # Default unmatched WarehouseId to -1 (preserve original behaviour)
        df_joined = df_joined.withColumn("WarehouseId", F.when(F.col("WarehouseId").isNull(), F.lit(-1)).otherwise(F.col("WarehouseId").cast("int")))

        return df_joined

    # -------------------------
    # Standardize ML
    # -------------------------
    def standardize_ml(
        self,
        df_ml: DataFrame,
        dim_wh: DataFrame,
        dim_sku: DataFrame,
        dim_channel: DataFrame,
    ) -> DataFrame:
        """
        - derive FirstDateOfMonth
        - rename business keys to SKUGroup / Branch / ChannelGroup
        - map SKUGroup -> SKUGroupId using dim_skugroup
        - join warehouse by Branch -> WarehouseName to get WarehouseId
        - join channel -> ChannelGroupId via string join
        - add RunDate and UserName='system'
        """
        self.logger.info("Standardizing ML dataframe ...")
        try:
            df = df_ml

            # FirstDateOfMonth at month grain
            df = df.withColumn("FirstDateOfMonth", F.date_trunc("month", F.col("Date")).cast("date"))

            # Rename known columns if needed
            if "SKU" in df.columns and "SKUGroup" not in df.columns:
                df = df.withColumnRenamed("SKU", "SKUGroup")
            if "Channel" in df.columns and "ChannelGroup" not in df.columns:
                df = df.withColumnRenamed("Channel", "ChannelGroup")

            # ensure string types for business keys
            df = df.withColumn("SKUGroup", F.coalesce(F.col("SKUGroup").cast("string"), F.lit(""))) \
                   .withColumn("Branch", F.coalesce(F.col("Branch").cast("string"), F.lit(""))) \
                   .withColumn("ChannelGroup", F.coalesce(F.col("ChannelGroup").cast("string"), F.lit("")))

            # SKUGroup -> SKUGroupId via dim_skugroup (string join)
            if "SKUGroupId" not in df.columns:
                sku_map = dim_sku.select(F.col("SKUGroup").cast("string").alias("SKUGroup"), F.col("SKUGroupId"))
                df = df.join(sku_map, on="SKUGroup", how="left")

            # Branch -> WarehouseId via WarehouseName join
            df = self.join_warehouse(df, dim_wh)

            # ChannelGroup -> ChannelGroupId (safe string join)
            if "ChannelGroupId" not in df.columns:
                dim_ch = dim_channel.select(F.col("ChannelGroup").cast("string").alias("ChannelGroup"), F.col("ChannelGroupId"))
                df = df.join(dim_ch, on="ChannelGroup", how="left")

            # add RunDate and default UserName (Option A)
            df = df.withColumn("RunDate", F.to_date(F.lit(self.run_date))).withColumn("UserName", F.lit("system"))

            self.logger.debug("ML standardization done; columns: %s", df.columns)
            return df

        except Exception as e:
            raise ForecastProcessingError(f"ML standardization failed: {e}") from e

    # -------------------------
    # Apply segmentation & exclude rules
    # -------------------------
    def apply_segmentation_rules(self, df_ml_std: DataFrame, sku_seg: DataFrame) -> DataFrame:
        self.logger.info("Applying segmentation and exclusion rules ...")
        try:
            df = df_ml_std.join(sku_seg.select("SKUGroupId", "XYZ_Class"), on="SKUGroupId", how="left")

            df = df.withColumn("IsZ", F.when(F.col("XYZ_Class") == "Z", F.lit(1)).otherwise(F.lit(0)))

            # Build exclude pattern boolean expression
            if self.exclude_patterns:
                pat_expr = F.lit(False)
                # Use safer substring matching instead of regex to avoid invalid regex patterns
                for p in self.exclude_patterns:
                    # skip empty patterns
                    if not p:
                        continue
                    pat_expr = pat_expr | F.col("SKUGroup").contains(p)
            else:
                pat_expr = F.lit(False)

            # SKU exact excludes (safe: if list empty, .isin([]) returns False)
            sku_isin_expr = F.col("SKUGroup").isin(*self.exclude_skus) if self.exclude_skus else F.lit(False)

            df = df.withColumn("IsExcluded", sku_isin_expr | pat_expr)

            df = df.withColumn("IsForecastable", F.when((F.col("IsZ") == 1) | (F.col("IsExcluded") == True), F.lit(0)).otherwise(F.lit(1))) \
                   .withColumn("MachineForecast", F.when(F.col("IsForecastable") == 0, F.lit(0.0)).otherwise(F.col("Forecast").cast("double")))

            # Ensure UserName exists and default to 'system'
            df = df.withColumn("UserName", F.when(F.col("UserName").isNull(), F.lit("system")).otherwise(F.col("UserName")))

            return df

        except Exception as e:
            raise ForecastProcessingError(f"Segmentation/exclusion processing failed: {e}") from e

    # -------------------------
    # Prepare fact_sales_3m (internal filter)
    # -------------------------
    def prepare_fact_sales_3m(self, fact_sales_monthly: DataFrame) -> DataFrame:
        self.logger.info("Preparing fact_sales_3m using FirstDateOfMonth relative to run_date ...")
        try:
            run_month = F.date_trunc("month", F.to_date(F.lit(self.run_date))).cast("date")
            start_3m = F.add_months(run_month, -12)

            fs3 = fact_sales_monthly.filter(
                (F.col("FirstDateOfMonth") >= start_3m) & (F.col("FirstDateOfMonth") < run_month)
            )
            return fs3
        except Exception as e:
            raise ForecastProcessingError(f"Preparing fact_sales_3m failed: {e}") from e

    # -------------------------
    # Build missing SKU master grid
    # -------------------------
    def build_missing_sku_grid(self, sku_seg: DataFrame, df_ml_seg: DataFrame, fact_sales_3m: DataFrame, horizon_months: List[date]) -> DataFrame:
        self.logger.info("Building missing SKU master grid ...")
        try:
            # SKUs present in sku_seg but missing from ML segmented input
            missing_skus_df = sku_seg.select("SKUGroupId").join(df_ml_seg.select("SKUGroupId").distinct(), on="SKUGroupId", how="left_anti")

            combos = fact_sales_3m.select("SKUGroupId", "WarehouseId", "ChannelGroupId").distinct()

            combo_with_missing = combos.join(missing_skus_df, on="SKUGroupId", how="inner").distinct()

            if not horizon_months:
                raise ForecastProcessingError("horizon_months empty when building master grid")

            # Create horizon_df from list of date objects/strings safely
            # convert to string 'YYYY-MM-DD' then to_date in spark
            horizon_rows = [(d.strftime("%Y-%m-%d"),) if isinstance(d, date) else (str(d),) for d in horizon_months]
            horizon_df = self.spark.createDataFrame(horizon_rows, schema=["FirstDateOfMonth"]) \
                                   .withColumn("FirstDateOfMonth", F.to_date(F.col("FirstDateOfMonth")))

            grid = combo_with_missing.crossJoin(horizon_df) \
                    .withColumn("MachineForecast", F.lit(0.0).cast("double")) \
                    .withColumn("IsForecastable", F.lit(0).cast("int")) \
                    .withColumn("RunDate", F.to_date(F.lit(self.run_date))) \
                    .withColumn("UserName", F.lit("system"))

            return grid

        except Exception as e:
            raise ForecastProcessingError(f"Master grid creation failed: {e}") from e

    # -------------------------
    # SCD-2: normalize IsActive in dim BEFORE join and compute IsSKUDiscontinued
    # -------------------------
    def apply_scd2_is_discontinued(self, df: DataFrame, sku_attr: DataFrame) -> DataFrame:
        self.logger.info("Applying SCD-2 IsActive normalization and deriving IsSKUDiscontinued ...")
        try:
            # Normalize IsActive in dimension before join
            dim = sku_attr.where(F.col("IsCurrent") == True).select(
                "SKUGroupId",
                normalize_is_active_expr("IsActive").alias("IsActiveNorm"),
                "EffectiveStartDate",
                "EffectiveEndDate"
            )

            # Join
            df = df.join(dim, on="SKUGroupId", how="left")

            # Default: if IsActiveNorm is NULL -> treat as active (not discontinued) => set 1 (active)
            df = df.withColumn("IsActiveNorm", F.when(F.col("IsActiveNorm").isNull(), F.lit(1)).otherwise(F.col("IsActiveNorm").cast("int")))

            # If IsActiveNorm == 0 -> discontinued = 1 else 0
            df = df.withColumn("IsSKUDiscontinued", F.when(F.col("IsActiveNorm") == 0, F.lit(1)).otherwise(F.lit(0)).cast("int"))

            # drop intermediate
            df = df.drop("IsActiveNorm")

            return df
        except Exception as e:
            raise ForecastProcessingError(f"SCD-2 processing failed: {e}") from e

    # -------------------------
    # Final enrichment: reason code, audit cols, FactForecastId
    # -------------------------
    def add_final_columns(self, df: DataFrame, dim_reason: DataFrame) -> DataFrame:
        self.logger.info("Adding final columns and metadata ...")
        try:
            # safe fetch NA reason id (may be missing)
            na_rows = dim_reason.where(F.col("ReasonCode") == "NA").select("ReasonId").limit(1).collect()
            na_reason_id = na_rows[0]["ReasonId"] if na_rows else None

            if "ReasonCode" in df.columns:
                df = df.join(dim_reason.select("ReasonCode", "ReasonId"), on="ReasonCode", how="left")
                df = df.withColumn("ReasonCodeId", F.when(F.col("ReasonId").isNull(), F.lit(na_reason_id)).otherwise(F.col("ReasonId").cast("int"))).drop("ReasonId")
            else:
                df = df.withColumn("ReasonCodeId", F.lit(na_reason_id).cast("int"))

            # Provide typed placeholders for possibly missing columns
            if "OverrideForecast" not in df.columns:
                df = df.withColumn("OverrideForecast", F.lit(None).cast("double"))
            if "Comments" not in df.columns:
                df = df.withColumn("Comments", F.lit(None).cast("string"))

            df = df.withColumn("UserName", F.when(F.col("UserName").isNull(), F.lit("system")).otherwise(F.col("UserName")))

            df = df.withColumn("LastForecastRunTs", F.to_date(F.lit(self.run_date)).cast("date")) \
                   .withColumn("LastUpdatedTs", F.current_timestamp())

            # Build a string key first (safe) and then convert to bigint only when non-empty
            fact_id_str = F.concat_ws("",
                                      F.coalesce(F.regexp_replace(F.col("FirstDateOfMonth").cast("string"), "-", ""), F.lit("")),
                                      F.coalesce(F.col("WarehouseId").cast("string"), F.lit("")),
                                      F.coalesce(F.col("ChannelGroupId").cast("string"), F.lit("")),
                                      F.coalesce(F.col("SKUGroupId").cast("string"), F.lit(""))
                                      ).alias("fact_id_str")

            df = df.withColumn("fact_id_str_tmp", fact_id_str)

            df = df.withColumn(
                "FactForecastId",
                F.when(F.length(F.col("fact_id_str_tmp")) > 0, F.col("fact_id_str_tmp").cast("bigint")).otherwise(F.lit(None).cast("bigint"))
            ).drop("fact_id_str_tmp")

            # Ensure IsFromMLModel exists (default 0)
            if "IsFromMLModel" not in df.columns:
                df = df.withColumn("IsFromMLModel", F.lit(0).cast("int"))

            # Final column list in order and ensure all columns present with correct types
            final_columns = [
                "FactForecastId",
                "FirstDateOfMonth",
                "SKUGroupId",
                "WarehouseId",
                "ChannelGroupId",
                "IsForecastable",
                "MachineForecast",
                "OverrideForecast",
                "LastForecastRunTs",
                "LastUpdatedTs",
                "ReasonCodeId",
                "Comments",
                "UserName",
                "IsSKUDiscontinued",
                "IsFromMLModel"
            ]

            # Add missing columns with explicit cast types (no void)
            for c in final_columns:
                if c not in df.columns:
                    target_type = self.type_map.get(c, "string")
                    df = df.withColumn(c, F.lit(None).cast(target_type))

            # cast existing columns to target types to avoid ambiguous types on JDBC write
            for c, t in self.type_map.items():
                if c in df.columns:
                    df = df.withColumn(c, F.col(c).cast(t))

            # select in deterministic order
            df = df.select(*final_columns)

            return df

        except Exception as e:
            raise ForecastProcessingError(f"Final column enrichment failed: {e}") from e

    # -------------------------
    # Main run
    # -------------------------
    def run(
        self,
        df_ml: DataFrame,
        sku_seg: DataFrame,
        fact_sales_monthly: DataFrame,
        sku_attr: DataFrame,
        dim_wh: DataFrame,
        dim_sku: DataFrame,
        dim_channel: DataFrame,
        dim_reason: DataFrame,
        fact_forecast_prev: Optional[DataFrame] = None,
        is_initial: bool = False
    ) -> DataFrame:
        self.logger.info("Starting FactForecast load pipeline (run_date=%s) ...", self.run_date)
        try:
            # validate inputs
            self._validate_sources(
                df_ml=df_ml,
                sku_seg=sku_seg,
                fact_sales_monthly=fact_sales_monthly,
                sku_attr=sku_attr,
                dim_wh=dim_wh,
                dim_sku=dim_sku,
                dim_channel=dim_channel,
                dim_reason=dim_reason
            )

            # logs (counts may be expensive on huge tables; consider removing in prod)
            try:
                self.logger.info(f"df_ml Count : {df_ml.count()}")
                self.logger.info(f"sku_seg Count : {sku_seg.count()}")
                self.logger.info(f"fact_sales_monthly Count : {fact_sales_monthly.count()}")
                self.logger.info(f"sku_attr Count : {sku_attr.count()}")
                self.logger.info(f"dim_wh Count : {dim_wh.count()}")
                self.logger.info(f"dim_sku Count : {dim_sku.count()}")
                self.logger.info(f"dim_channel Count : {dim_channel.count()}")
                self.logger.info(f"dim_reason Count : {dim_reason.count()}")
            except Exception:
                self.logger.warning("One or more .count() calls failed or are expensive; continuing without counts.")

            # 1. Standardize ML
            df_ml_std = self.standardize_ml(df_ml, dim_wh, dim_sku, dim_channel)

            # 2. Apply segmentation & excludes
            df_ml_seg = self.apply_segmentation_rules(df_ml_std, sku_seg)

            self.logger.info("Is initial run: %s", is_initial)

            # 4. horizon months (collect small list - safe)
            rows = df_ml_seg.select("FirstDateOfMonth").distinct().orderBy("FirstDateOfMonth").collect()
            months = [r["FirstDateOfMonth"] for r in rows if r["FirstDateOfMonth"] is not None]
            if is_initial:
                horizon_months = months
            else:
                horizon_months = months[:12]

            if not horizon_months:
                raise ForecastProcessingError("No horizon months found in ML after standardization.")

            self.logger.info("Horizon months detected: %s", horizon_months)

            # 5. prepare fact_sales_3m from full fact_sales_monthly
            fact_sales_3m = self.prepare_fact_sales_3m(fact_sales_monthly)

            # 6. master grid
            master_grid = self.build_missing_sku_grid(sku_seg, df_ml_seg, fact_sales_3m, horizon_months)

            # 7. combine ML + master grid (align columns)
            ml_cols = set(df_ml_seg.columns)
            grid_cols = set(master_grid.columns)
            # ensure both frames have same columns (add typed nulls)
            for c in (ml_cols - grid_cols):
                master_grid = master_grid.withColumn(c, F.lit(None).cast("string"))
            for c in (grid_cols - ml_cols):
                df_ml_seg = df_ml_seg.withColumn(c, F.lit(None).cast("string"))

            combined = df_ml_seg.select(sorted(list(ml_cols.union(grid_cols)))) \
                       .unionByName(master_grid.select(sorted(list(ml_cols.union(grid_cols)))), allowMissingColumns=True)

            combined = combined.dropDuplicates(["FirstDateOfMonth", "WarehouseId", "ChannelGroupId", "SKUGroupId"])

            # 8. apply scd-2
            combined = self.apply_scd2_is_discontinued(combined, sku_attr)

            # 9. handle dropped SKUs in overlap for monthly runs
            if (not is_initial) and (fact_forecast_prev is not None):
                try:
                    prev_rows = fact_forecast_prev.select("FirstDateOfMonth").distinct().collect()
                    prev_months = [r["FirstDateOfMonth"] for r in prev_rows if r["FirstDateOfMonth"] is not None]
                    overlap = sorted(list(set(prev_months).intersection(set(horizon_months))))
                    if overlap:
                        current_overlap = combined.where(F.col("FirstDateOfMonth").isin(overlap)).select("FirstDateOfMonth", "WarehouseId", "ChannelGroupId", "SKUGroupId").distinct()
                        prev_overlap = fact_forecast_prev.where(F.col("FirstDateOfMonth").isin(overlap)).select("FirstDateOfMonth", "WarehouseId", "ChannelGroupId", "SKUGroupId").distinct()
                        dropped = prev_overlap.join(current_overlap, on=["FirstDateOfMonth", "WarehouseId", "ChannelGroupId", "SKUGroupId"], how="left_anti")
                        if dropped.count() > 0:
                            dropped_rows = dropped.withColumn("MachineForecast", F.lit(0.0).cast("double")) \
                                                  .withColumn("IsForecastable", F.lit(0).cast("int")) \
                                                  .withColumn("RunDate", F.to_date(F.lit(self.run_date))).withColumn("UserName", F.lit("system"))
                            dropped_rows = self.apply_scd2_is_discontinued(dropped_rows, sku_attr)
                            for c in set(combined.columns) - set(dropped_rows.columns):
                                dropped_rows = dropped_rows.withColumn(c, F.lit(None).cast("string"))
                            for c in set(dropped_rows.columns) - set(combined.columns):
                                combined = combined.withColumn(c, F.lit(None).cast("string"))
                            combined = combined.unionByName(dropped_rows.select(sorted(list(combined.columns))), allowMissingColumns=True) \
                                               .dropDuplicates(["FirstDateOfMonth", "WarehouseId", "ChannelGroupId", "SKUGroupId"])
                except Exception as e:
                    self.logger.warning("Dropped-in-overlap handling failed: %s", e)

            # 10. final enrichment
            final_df = self.add_final_columns(combined, dim_reason)

            final_df = final_df.dropDuplicates(["FirstDateOfMonth", "WarehouseId", "ChannelGroupId", "SKUGroupId"])
            self.logger.info("FactForecast pipeline completed; returning final DataFrame.")
            return final_df

        except Exception as e:
            self.logger.error("Pipeline failed: %s", e)
            raise ForecastProcessingError(f"Pipeline failed: {e}") from e

# COMMAND ----------

def run_pipeline(spark: SparkSession, config_dict: Dict[str, Any], logger, log_table_path: str, bookmark_mgr, pipeline_id: str, folder: str, sql_client, run_date):
    # Runs the forecast integration pipeline for a given folder.
    # Loads configuration, reads required Delta tables, determines run type (initial/incremental),
    # transforms forecast data, writes results to Azure SQL and backup Delta, and logs progress/errors.
    try:
        logger.info(f"Forecast Ingestion Started for run date: {run_date}.")
        # ---------------------------------------------------------
        # 1️⃣ Validate configuration
        # ---------------------------------------------------------
        logger.info("Validating configuration sections...")

        required_sections = ["dim_warehouse", "dim_skugroup", "dim_skugroup_attributes", "dim_channelgroup", "dim_forecast_override_reasoncode", "primary_keys", "fact_table_name", "backup_table_path"]

        for section in required_sections:
            if not config_dict.get(section):
                msg = f"Missing configuration key: '{section}'. Please verify your YAML file."
                logger.error(msg)
                raise ValueError(msg)

        # Optional section
        skug_segmentation = config_dict.get("dim_skug_segmentation", None)

        logger.info("Configuration validation successful.")

        # ---------------------------------------------------------
        # 2️⃣ Load delta tables
        # ---------------------------------------------------------
        logger.info("Loading Delta tables into DataFrames...")

        try:
            # 1. Convert to date object
            run_date_dt = datetime.strptime(run_date, "%Y%m%d")

            # 2. Convert to YYYY-MM-DD string
            run_date = run_date_dt.strftime("%Y-%m-%d")

            def read_delta(path_key: str):
                abs_path = get_absolute_path(config_dict[path_key])
                logger.debug(f"Reading Delta table for '{path_key}' from {abs_path}")
                return spark.read.format("delta").load(abs_path)

            df_forecast = spark.read.format("delta").load(folder)
            if "SKU" in df_forecast.columns:
                df_forecast = df_forecast.withColumnRenamed("SKU", "SKUGroup")
            if "Actuals" not in df_forecast.columns:
                df_forecast = df_forecast.withColumn("IsFromMLModel", F.lit(True).cast("boolean"))
            dim_warehouse = read_delta("dim_warehouse")
            dim_skugroup = read_delta("dim_skugroup")
            dim_channelgroup = read_delta("dim_channelgroup")
            dim_forecast_override_reasoncode = read_delta("dim_forecast_override_reasoncode")
            dim_skugroup_attributes = read_delta("dim_skugroup_attributes").filter(F.col("IsCurrent") == True)
            df_fact_sales = read_delta("fact_sales_monthly")
            return_value = (df_fact_sales.select(F.date_format(F.add_months(F.max("FirstDateOfMonth"), 1), "yyyy-MM-dd")).first()[0])

            # Convert run_date string to PySpark date literal
            run_date_lit = F.to_date(F.lit(run_date))

            # Compute first day of current month
            first_day_curr_month = F.date_trunc("month", run_date_lit)

            # Compute first day of 3 months ago
            first_day_3_months_ago = F.add_months(first_day_curr_month, -3)

            # Filter df_fact_sales for last 3 full months
            df_fact_sales_3_months = (
                df_fact_sales
                .filter(
                    (F.col("FirstDateOfMonth") >= first_day_3_months_ago) &
                    (F.col("FirstDateOfMonth") < first_day_curr_month)
                )
            )

            dim_skug_segmentation = read_delta("dim_skug_segmentation") if skug_segmentation else None

            logger.info("All Delta tables loaded successfully.")

        except Exception as e:
            msg = f"Failed while reading source tables. Error: {e}"
            logger.exception(msg)
            raise RuntimeError(msg)

        # ---------------------------------------------------------
        # 3️⃣ Determine if this is first run or incremental
        # ---------------------------------------------------------
        logger.info("Determining if this is a first run or incremental load...")
        first_run = True
        try:
            fact_table_name = config_dict.get("fact_table_name", "EDW.FactForecastStaging")
            backup_table_path = config_dict.get("backup_table_path", "gold: facts/fact_forecast_backup")

            logger.info(f"Using staging table: {fact_table_name}")
            logger.info(f"Using backup table: {backup_table_path}")

            fetch_status = sql_client.fetch(query=f"SELECT * FROM {fact_table_name}")
            existing_fact_forecast = fetch_status["dataframe"]
            if existing_fact_forecast.count() > 0:
                first_run = False
                logger.info(f"Existing data detected in table {fact_table_name} — proceeding with incremental (monthly) run.")
            else:
                logger.warning(f"No existing data found in {fact_table_name} table. Treating this as first run ingestion.")

        except Exception as e:
            logger.warning(f"Error while fetching data from {fact_table_name}. Treating this as first run ingestion.")

        # ---------------------------------------------------------
        # 4️⃣ Execute forecast transformation logic
        # ---------------------------------------------------------
        logger.info("Starting forecast transformation process...")

        try:

            loader = FactForecastLoader(spark=spark, logger=logger, run_date=run_date, exclude_skus=config_dict.get("exclude_skus", "[]"), exclude_patterns=config_dict.get("exclude_patterns", "[]"))

            # Initial load
            if first_run:
                logger.info("Executing Run-1 (initial load).")
                existing_fact_forecast=None
            else:
                logger.info("Executing Run-2 (monthly incremental).")

            final_df = loader.run(df_ml=df_forecast, sku_seg=dim_skug_segmentation, fact_sales_monthly=df_fact_sales_3_months, sku_attr=dim_skugroup_attributes, dim_wh=dim_warehouse, dim_sku=dim_skugroup, dim_channel=dim_channelgroup, dim_reason=dim_forecast_override_reasoncode, fact_forecast_prev=existing_fact_forecast, is_initial=first_run)
            logger.info(f"removing grid records Final df count: {final_df.count()}")
            logger.info("Forecast transformation completed successfully.")
            logger.debug(f"Staging schema: {final_df.printSchema()}")

        except Exception as e:
            msg = f"Forecast transformation failed: {e}"
            logger.exception(msg)
            raise RuntimeError(msg)

        # ---------------------------------------------------------
        # 5️⃣ Write to Azure SQL
        # ---------------------------------------------------------
        logger.info("Writing results to Azure SQL tables...")

        try:
            primary_keys = config_dict.get("primary_keys")

            if first_run:
                result_stage = sql_client.insert(final_df, fact_table_name)
            else:
                result_stage = sql_client.merge(final_df, fact_table_name, primary_keys)

            if result_stage.get("status") == "SUCCESS":
                logger.info(f"✅ Successfully merged data to Fact table '{fact_table_name}'.")
            else:
                raise Exception(result_stage.get("error", "Unknown staging table write error."))

            final_df.write.mode("append").partitionBy("LastForecastRunTs").format("delta").save(get_absolute_path(backup_table_path))

            return return_value
        except Exception as e:
            msg = f"Error writing data to Azure SQL: {e}"
            logger.exception(msg)
            raise RuntimeError(msg)

        logger.info(f"Pipeline {pipeline_id} completed successfully ✅.")

    except Exception as e:
        logger.error(f"Pipeline {pipeline_id} failed with error: {e}")
        logger.debug(traceback.format_exc())
        raise  # Re-raise for Databricks job failure detection

# COMMAND ----------

# ---------------------------
# Main function
# ---------------------------
def main(spark, config_dict, logger, log_table_path, bookmark_path, yaml_reader, pipeline_id):
    try:
        forecast_path = config_dict.get("forecast", None)
        if not forecast_path:
            raise Exception("Forecast path not found in config file.")

        logger.info("Starting Forecast Integration Pipeline")

        forecast_path = get_absolute_path(forecast_path)
        bookmark_mgr = BookmarkManager(spark=spark, bookmark_path=get_absolute_path("silver: model_forecast/bookmark"), logger=logger)
        folders = bookmark_mgr.list_folders(forecast_path)
        pending = bookmark_mgr.get_unbookmarked_folders(folders)
        pending = sorted(pending)
        if len(pending) == 0:
            logger.warning("No new folders to process...")
        else:
            sql_client = AzureSQLClient(spark, Hostname, Database, TenantId, ClientId, ClientApplicationSecret, logger)
            
            for folder in pending:
                logger.info(f"Processing folder {folder}...")
                
                last_forecast_str = run_pipeline(spark, config_dict, logger, log_table_path, bookmark_mgr, pipeline_id, f"{forecast_path}/{folder}", sql_client, folder)
                
            
                # Step 3 – Bookmark new folders
                bookmark_mgr.add_bookmarks([folder])

                # Optional – Show table
                bookmark_mgr.refresh_bookmark_table()

                logger.info(f"last_forecast_str: {last_forecast_str}")

            df_final = (
                spark.createDataFrame([(last_forecast_str)], ["last_forecast_str"])
                .withColumn("LastForecastMonth", F.to_date("last_forecast_str", "yyyy-MM-dd"))
                .withColumn("NextForecastMonth", F.add_months(F.col("LastForecastMonth"), 1))
                .withColumn("ForecastOverrideCutoff", F.add_months(F.col("LastForecastMonth"), 2))
                .withColumn("LastModified", F.current_timestamp())
                .select(
                    "NextForecastMonth",
                    "LastForecastMonth",
                    "ForecastOverrideCutoff",
                    "LastModified"
                )
            )
            display(df_final)
            result_stage = sql_client.insert(df_final, config_dict.get("forecast_info", "dbo.ForecastInfo"), "overwrite")
            if result_stage.get("status") == "SUCCESS":
                logger.info(f"Successfully updated ForecastInfo table.")
            else:
                raise Exception(result_stage.get("error", "Unknown forecast_info table write error."))
        logger.info("Pipeline finished.")
    except Exception as exc:
        logger.error(f"Fatal error in main: {exc}")
        traceback.print_exc()
        raise exc

# COMMAND ----------

if __name__ == "__main__":
    try:
        pipeline_id = str(uuid.uuid4())
        logger = SimpleLogger("ForecastToFact", level="DEBUG")
        logger.info("Reading config yaml file")
        yaml_reader = YamlReader(logger)
        config = yaml_reader.read_yaml(forecast_config_path)
        main(spark, config, logger, log_table_path, bookmark_path, yaml_reader, pipeline_id)
        current_timestamp = datetime.now().strftime("%y%m%d_%H%M%S")
        logger.save_logs(f"{models_layer_path}/log_file/{pipeline_id}_{current_timestamp}.log")
    except Exception as e:
        raise e