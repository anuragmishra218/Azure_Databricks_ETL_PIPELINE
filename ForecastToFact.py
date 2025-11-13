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

from typing import Tuple, Optional
from datetime import date
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

def process_forecast_run(
    spark: SparkSession,
    forecast_ml: DataFrame,
    amf_sku_group_attributes: DataFrame,
    dim_skugroup: DataFrame,
    dim_warehouse: DataFrame,
    sku_segmentation_final: DataFrame,
    dim_channelgroup: DataFrame,
    dim_forecast_override_reasoncode: DataFrame,
    existing_fact_forecast: Optional[DataFrame],
    mode: str,
    snapshot_date: date,
    prev_h1_start: Optional[date] = None,
    prev_h1_end: Optional[date] = None,
    history_cutoff_date: Optional[date] = None
) -> Tuple[DataFrame, DataFrame]:
    """
    Corrected version. See previous docs for parameter details.
    """
    forecast_ml = trim_cols(forecast_ml)
    reason_id_na = dim_forecast_override_reasoncode.filter(F.col("ReasonCode") == "NA").select("ReasonId").first()["ReasonId"]
    # normalize forecast_ml: first day of month as date
    ml = forecast_ml.select(
        F.col("SKUGroup"),
        F.col("Branch"),
        F.col("Channel"),
        F.to_date(F.trunc(F.col("Date"), "month")).alias("FirstDateOfMonth"),
        F.col("Forecast").alias("ML_Forecast"),
        F.col("Actuals").alias("Actuals")
    )

    # Minimal projections
    attrs = amf_sku_group_attributes.select(
        F.col("SKUGroupId"),
        F.col("SKUGroup"),
        F.col("skugroupProductCategory").alias("Category"),
        F.col("skugroupProductSubCategory").alias("SubCategory"),
        F.col("IsActive")
    )

    skudim = dim_skugroup.select("SKUGroupId", "SKUGroup")
    wh = dim_warehouse.select("WarehouseId", "WarehouseCode", "WarehouseName")
    ch = dim_channelgroup.select("ChannelGroupId", "ChannelGroup")
    seg = sku_segmentation_final.select("SKUGroupId", "XYZ_Class")

    # Broadcast small dims
    attrs_b = F.broadcast(attrs)
    skudim_b = F.broadcast(skudim)
    ch_b = F.broadcast(ch)
    seg_b = F.broadcast(seg)
    wh_b = F.broadcast(wh)

    # Map SKUGroup -> SKUGroupId (prefer dimension, fallback to attributes)
    ml_mapped = ml.join(skudim_b, on="SKUGroup", how="left") \
                  .join(attrs_b.withColumnRenamed("SKUGroupId", "Attr_SKUGroupId").select("SKUGroup","Attr_SKUGroupId"),
                        on="SKUGroup", how="left") \
                  .withColumn("SKUGroupId", F.coalesce(F.col("SKUGroupId"), F.col("Attr_SKUGroupId"))) \
                  .drop("Attr_SKUGroupId")

    # Prepare Branch trimmed
    ml_mapped = ml_mapped.withColumn("Branch_trim", F.trim(F.col("Branch")))

    # 1) Join by WarehouseName
    ml_with_wh_name = ml_mapped.join(wh_b.withColumnRenamed("WarehouseName","WH_Name"), 
                                     ml_mapped.Branch_trim == F.col("WH_Name"), how="left") \
                               .withColumnRenamed("WarehouseId", "WarehouseId_by_name") \
                               .drop("WH_Name")

    # 2) Join by WarehouseCode (compare Branch_trim to WarehouseCode casted to string)
    wh_code_str = wh_b.withColumn("WarehouseCode_str", F.col("WarehouseCode").cast("string")) \
                      .select("WarehouseId", "WarehouseCode_str")
    ml_with_wh_code = ml_with_wh_name.join(wh_code_str, ml_with_wh_name.Branch_trim == wh_code_str.WarehouseCode_str, how="left") \
                                     .withColumnRenamed("WarehouseId", "WarehouseId_by_code") \
                                     .drop("WarehouseCode_str")

    # Coalesce the WarehouseId from name join first, then code join, else NULL
    ml_with_wh = ml_with_wh_code.withColumn("WarehouseId",
                    F.coalesce(F.col("WarehouseId_by_name"), F.col("WarehouseId_by_code"))) \
                                .drop("WarehouseId_by_name", "WarehouseId_by_code")

    # Join channel
    ml_with_keys = ml_with_wh.join(ch_b, ml_with_wh.Channel == ch_b.ChannelGroup, how="left")

    # Join attributes and segmentation
    full = ml_with_keys.join(attrs_b, on=["SKUGroupId","SKUGroup"], how="left") \
                       .join(seg_b, on="SKUGroupId", how="left")

    # Derive flags
    full = full.withColumn(
    "IsSKUDiscontinued",
    F.when(F.col("IsActive") == "Inactive", F.lit(1))
     .when(F.col("IsActive").isNull(), F.lit(0))
     .otherwise(F.lit(0))).withColumn("IsXYZ_Z", F.when(F.col("XYZ_Class") == "Z", F.lit(1)).otherwise(F.lit(0))).withColumn("MachineForecast_raw", F.col("ML_Forecast")).select(
                   "FirstDateOfMonth", "WarehouseId", "SKUGroupId", "ChannelGroupId",
                   "Branch_trim", "Category", "SubCategory", "SKUGroup", "Channel",
                   "ML_Forecast", "Actuals", "IsSKUDiscontinued", "IsXYZ_Z", "MachineForecast_raw"
               )

    snapshot_dt = F.lit(snapshot_date.isoformat())

    if mode == "initial":
        staging = full.withColumn("IsForecastable", F.lit(1)) \
                      .withColumn("MachineForecast", F.col("MachineForecast_raw")) \
                      .withColumn("OverrideForecast", F.lit(None).cast("double")) \
                      .withColumn("Comments", F.lit(None).cast("string")) \
                      .withColumn("UserName", F.lit(None).cast("string")) \
                      .withColumn("ReasonCodeId", F.lit(None).cast("int")) \
                      .withColumn("SnapshotDate", snapshot_dt) \
                      .withColumnRenamed("Branch_trim", "Branch") \
                      .withColumnRenamed("ML_Forecast", "Forecast")
                      

    elif mode == "monthly":
        if prev_h1_start is None or prev_h1_end is None or history_cutoff_date is None:
            raise ValueError("monthly mode requires prev_h1_start, prev_h1_end and history_cutoff_date")
        if existing_fact_forecast is None:
            raise ValueError("existing_fact_forecast is required for monthly mode")

        # Prepare ml_keyed
        ml_keyed = full.withColumnRenamed("MachineForecast_raw", "ML_MachineForecast") \
                       .withColumnRenamed("ML_Forecast", "Forecast") \
                       .withColumnRenamed("Branch_trim", "Branch") \
                       .withColumn("IsForecastableML", F.when(F.col("IsXYZ_Z") == 1, F.lit(0)).otherwise(F.lit(1))) \
                       .withColumn("MachineForecastML", F.when(F.col("IsXYZ_Z") == 1, F.lit(0.0)).otherwise(F.col("ML_MachineForecast"))) \
                       .select(
                           "FirstDateOfMonth", "WarehouseId", "SKUGroupId", "ChannelGroupId",
                           "Branch", "Category", "SubCategory", "SKUGroup", "Channel",
                           "Forecast", "Actuals", "MachineForecastML", "IsForecastableML", "IsSKUDiscontinued", "IsXYZ_Z"
                       )

        # prepare existing fact with date normalized
        fact = existing_fact_forecast.withColumn("FirstDateOfMonth", F.to_date("FirstDateOfMonth")) \
                                     .select("FirstDateOfMonth","WarehouseId","SKUGroupId","ChannelGroupId","MachineForecast","IsForecastable","OverrideForecast","Comments","UserName","ReasonCodeId")

        # filter previous H1
        fact_prev_h1 = fact.filter((F.col("FirstDateOfMonth") >= F.lit(prev_h1_start.isoformat())) &
                                   (F.col("FirstDateOfMonth") <= F.lit(prev_h1_end.isoformat())))

        # Overlap: inner join on keys
        overlap = ml_keyed.alias("m").join(fact_prev_h1.alias("f"),
                  on=[ "FirstDateOfMonth","WarehouseId","SKUGroupId","ChannelGroupId" ], how="inner") \
            .select("m.*") \
            .withColumn("IsForecastable", F.when(F.col("IsXYZ_Z") == 1, F.lit(0)).otherwise(F.lit(1))) \
            .withColumn("MachineForecast", F.col("MachineForecastML")) \
            .withColumn("OverrideForecast", F.lit(None).cast("double")) \
            .withColumn("Comments", F.lit(None).cast("string")) \
            .withColumn("UserName", F.lit(None).cast("string")) \
            .withColumn("ReasonCodeId", F.lit(None).cast("int")) \
            .withColumn("SnapshotDate", snapshot_dt) \
            .select(
                "FirstDateOfMonth", "WarehouseId", "SKUGroupId", "ChannelGroupId",
                "Branch","Category","SubCategory","SKUGroup","Channel",
                "Forecast","Actuals","MachineForecast","IsForecastable","IsSKUDiscontinued",
                "OverrideForecast","Comments","UserName","ReasonCodeId","SnapshotDate"
            )

        # New tail: ML keys not in previous H1
        new_tail = ml_keyed.alias("m").join(fact_prev_h1.alias("f"),
                     on=[ "FirstDateOfMonth","WarehouseId","SKUGroupId","ChannelGroupId" ], how="left_anti") \
            .withColumn("IsForecastable", F.when(F.col("IsXYZ_Z") == 1, F.lit(0)).otherwise(F.lit(1))) \
            .withColumn("MachineForecast", F.col("MachineForecastML")) \
            .withColumn("OverrideForecast", F.lit(None).cast("double")) \
            .withColumn("Comments", F.lit(None).cast("string")) \
            .withColumn("UserName", F.lit(None).cast("string")) \
            .withColumn("ReasonCodeId", F.lit(None).cast("int")) \
            .withColumn("SnapshotDate", snapshot_dt) \
            .select(
                "FirstDateOfMonth", "WarehouseId", "SKUGroupId", "ChannelGroupId",
                "Branch","Category","SubCategory","SKUGroup","Channel",
                "Forecast","Actuals","MachineForecast","IsForecastable","IsSKUDiscontinued",
                "OverrideForecast","Comments","UserName","ReasonCodeId","SnapshotDate"
            )

        # Dropped keys: present in prev H1 but not in new ML
        dropped = fact_prev_h1.alias("f").join(ml_keyed.alias("m"),
                     on=[ "FirstDateOfMonth","WarehouseId","SKUGroupId","ChannelGroupId" ], how="left_anti").join(seg_b, on="SKUGroupId", how="left").withColumn("MachineForecast", F.when(F.col("XYZ_Class") == "Z", F.lit(0.0)).otherwise(F.col("MachineForecast"))).withColumn("IsForecastable", F.when(F.col("XYZ_Class") == "Z", F.lit(0)).otherwise(F.lit(0))).withColumn("Forecast", F.lit(None).cast("double")).withColumn("Actuals", F.lit(None).cast("double")).withColumn("SnapshotDate", snapshot_dt).select(
                "FirstDateOfMonth", "WarehouseId", "SKUGroupId", "ChannelGroupId",
                F.lit(None).cast("string").alias("Branch"),
                F.lit(None).cast("string").alias("Category"),
                F.lit(None).cast("string").alias("SubCategory"),
                F.lit(None).cast("string").alias("SKUGroup"),
                F.lit(None).cast("string").alias("Channel"),
                "Forecast","Actuals","MachineForecast","IsForecastable",
                "OverrideForecast","Comments","UserName","ReasonCodeId","SnapshotDate"
            )

        # Historical flip: FirstDateOfMonth <= history_cutoff_date -> set IsForecastable = 0
        history_cutoff_lit = F.lit(history_cutoff_date.isoformat())
        historical_to_flip = fact.filter(F.col("FirstDateOfMonth") <= history_cutoff_lit) \
                                 .withColumn("IsForecastable", F.lit(0)) \
                                 .withColumn("Forecast", F.lit(None).cast("double")) \
                                 .withColumn("Actuals", F.lit(None).cast("double")) \
                                 .withColumn("SnapshotDate", snapshot_dt) \
                                 .select(
                                     "FirstDateOfMonth","WarehouseId","SKUGroupId","ChannelGroupId",
                                     F.lit(None).cast("string").alias("Branch"),
                                     F.lit(None).cast("string").alias("Category"),
                                     F.lit(None).cast("string").alias("SubCategory"),
                                     F.lit(None).cast("string").alias("SKUGroup"),
                                     F.lit(None).cast("string").alias("Channel"),
                                     "Forecast","Actuals","MachineForecast","IsForecastable",
                                     "OverrideForecast","Comments","UserName","ReasonCodeId","SnapshotDate"
                                 )

        # Union all staging rows
        staging = overlap.unionByName(new_tail, allowMissingColumns=True) \
                         .unionByName(dropped, allowMissingColumns=True) \
                         .unionByName(historical_to_flip, allowMissingColumns=True)
    else:
        raise ValueError("Unsupported mode. Use 'initial' or 'monthly'.")

    staging = generate_fact_forecast_id(staging, ["FirstDateOfMonth","WarehouseId","SKUGroupId","ChannelGroupId"])
    staging = staging.selectExpr("FactForecastId", "FirstDateOfMonth", "WarehouseId", "SKUGroupId", "ChannelGroupId","MachineForecast","IsForecastable","IsSKUDiscontinued","OverrideForecast","Comments","UserName","ReasonCodeId", "SnapshotDate as LastForecastRunTs")

    staging = staging.withColumn("UserName", F.when(F.col("UserName").isNull(), F.lit("system")).otherwise(F.col("UserName")))
    staging = staging.withColumn("LastUpdatedTs", F.current_timestamp())
    staging = staging.dropDuplicates(["FirstDateOfMonth","WarehouseId","SKUGroupId","ChannelGroupId"])
    staging = staging.withColumn("ReasonCodeId", F.coalesce(F.col("ReasonCodeId"), F.lit(reason_id_na)))
    staging = staging.withColumn("IsSKUDiscontinued", F.coalesce(F.col("IsSKUDiscontinued"), F.lit(0)))

    backup = staging.select("FirstDateOfMonth", "WarehouseId", "SKUGroupId", "ChannelGroupId", "MachineForecast", "LastForecastRunTs")

    # Drop rows where SKUGroupId is null in both DataFrames
    staging = staging.filter(F.col("SKUGroupId").isNotNull())
    backup = backup.filter(F.col("SKUGroupId").isNotNull())
    return staging, backup


# COMMAND ----------

def run_pipeline(spark: SparkSession, config_dict: Dict[str, Any], logger, log_table_path: str, bookmark_mgr, pipeline_id: str, folder: str, sql_client):
    # Runs the forecast integration pipeline for a given folder.
    # Loads configuration, reads required Delta tables, determines run type (initial/incremental),
    # transforms forecast data, writes results to Azure SQL and backup Delta, and logs progress/errors.
    try:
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
            def read_delta(path_key: str):
                abs_path = get_absolute_path(config_dict[path_key])
                logger.debug(f"Reading Delta table for '{path_key}' from {abs_path}")
                return spark.read.format("delta").load(abs_path)

            df_forecast = spark.read.format("delta").load(folder)
            if "SKU" in df_forecast.columns:
                df_forecast = df_forecast.withColumnRenamed("SKU", "SKUGroup")
            if "Actuals" not in df_forecast.columns:
                df_forecast = df_forecast.withColumn("Actuals", F.lit(None).cast("double"))
            dim_warehouse = read_delta("dim_warehouse")
            dim_skugroup = read_delta("dim_skugroup")
            dim_channelgroup = read_delta("dim_channelgroup")
            dim_forecast_override_reasoncode = read_delta("dim_forecast_override_reasoncode")
            dim_skugroup_attributes = read_delta("dim_skugroup_attributes")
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
            run_date = config_dict.get("run_date", "2025-08-01")
            history_cutoff = config_dict.get("history_cutoff", "2025-07-01")
            prev_h1_end = config_dict.get("prev_h1_end", "2026-07-01")

            # Initial load
            if first_run:
                logger.info("Executing Run-1 (initial load).")
                staging_df, backup_df = process_forecast_run(
                    spark=spark,
                    forecast_ml=df_forecast,
                    amf_sku_group_attributes=dim_skugroup_attributes,
                    dim_skugroup=dim_skugroup,
                    dim_warehouse=dim_warehouse,
                    sku_segmentation_final=dim_skug_segmentation,
                    dim_channelgroup=dim_channelgroup,
                    dim_forecast_override_reasoncode=dim_forecast_override_reasoncode,
                    existing_fact_forecast=None,
                    mode="initial",
                    snapshot_date=datetime.strptime(history_cutoff, "%Y-%m-%d").date()
                )
            else:
                logger.info("Executing Run-2 (monthly incremental).")
                
                staging_df, backup_df = process_forecast_run(
                    spark=spark,
                    forecast_ml=df_forecast,
                    amf_sku_group_attributes=dim_skugroup_attributes,
                    dim_skugroup=dim_skugroup,
                    dim_warehouse=dim_warehouse,
                    sku_segmentation_final=dim_skug_segmentation,
                    dim_channelgroup=dim_channelgroup,
                    dim_forecast_override_reasoncode=dim_forecast_override_reasoncode,
                    existing_fact_forecast=existing_fact_forecast,
                    mode="monthly",
                    snapshot_date=datetime.strptime(run_date, "%Y-%m-%d").date(),
                    prev_h1_start=datetime.strptime(run_date, "%Y-%m-%d").date(),
                    prev_h1_end=datetime.strptime(history_cutoff, "%Y-%m-%d").date(),
                    history_cutoff_date=datetime.strptime(history_cutoff, "%Y-%m-%d").date()
                )

            logger.info("Forecast transformation completed successfully.")
            logger.debug(f"Staging schema: {staging_df.printSchema()}")
            logger.debug(f"Backup schema: {backup_df.printSchema()}")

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
                result_stage = sql_client.insert(staging_df, fact_table_name)
            else:
                result_stage = sql_client.merge(staging_df, fact_table_name, primary_keys)

            if result_stage.get("status") == "SUCCESS":
                logger.info(f"✅ Successfully merged data to Fact table '{fact_table_name}'.")
            else:
                raise Exception(result_stage.get("error", "Unknown staging table write error."))

            backup_df.write.mode("append").partitionBy("LastForecastRunTs").format("delta").save(get_absolute_path(backup_table_path))
            
            result_kpi = load_data_from_sql(spark=spark, sql_client=sql_client, logger=logger, query=f'SELECT * FROM {config_dict.get("forecast_kpi_function", "dbo.fn_Forecast_KPIs_Current(NULL)")}', target_table=config_dict.get("target_table", "EDW.FactForecastKPIsCurrent_Stage"), truncate_before_insert=True, sanitize_decimal_cols=config_dict.get("decimal_cols", []))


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
        if len(pending) == 0:
            logger.warning("No new folders to process...")
        else:
            sql_client = AzureSQLClient(spark, Hostname, Database, TenantId, ClientId, ClientApplicationSecret, logger)
            for folder in pending:
                logger.info(f"Processing folder {folder}...")
                
                run_pipeline(spark, config_dict, logger, log_table_path, bookmark_mgr, pipeline_id, f"{forecast_path}/{folder}", sql_client)
            
                # Step 3 – Bookmark new folders
                bookmark_mgr.add_bookmarks([folder])

                # Optional – Show table
                bookmark_mgr.refresh_bookmark_table()

            df_final = (
                spark.createDataFrame([(bookmark_mgr.get_latest_bookmark(),)], ["last_forecast_str"])
                .withColumn("LastForecastMonth", F.to_date("last_forecast_str", "yyyyMMdd"))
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