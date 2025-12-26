# Databricks notebook source
# MAGIC %run ./utility_classes

# COMMAND ----------

dbutils.widgets.text("forecast_config_path", "configs/fact_cust_num_config.yaml", "Path of Forecast Config YAML File")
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

class DeltaMergeError(Exception):
    """Custom exception for Delta merge operations."""
    pass


def merge_or_create_delta(spark, path: str, df: DataFrame, primary_keys: list, logger=None):
    """
    Creates Delta table at 'path' if missing, otherwise MERGEs df into it.

    Parameters:
        spark (SparkSession)
        path (str): Delta table path
        df (DataFrame): Data to merge
        primary_keys (list[str]): Key columns for merge
        logger: Logger (optional)

    Raises:
        DeltaMergeError: For any failure during create/merge
    """

    try:
        # ----------------------------- #
        # Validation
        # ----------------------------- #
        if df is None or not isinstance(df, DataFrame):
            raise DeltaMergeError("Invalid DataFrame supplied.")

        if not primary_keys or not isinstance(primary_keys, list):
            raise DeltaMergeError("primary_keys must be a non-empty list.")

        if not path or not isinstance(path, str):
            raise DeltaMergeError("Invalid delta table path.")

        # ----------------------------- #
        # Logging helper
        # ----------------------------- #
        def log(msg):
            if logger:
                try:
                    logger.info(msg)
                except Exception:
                    pass
            else:
                print("[INFO]", msg)

        def log_error(msg):
            if logger:
                try:
                    logger.error(msg)
                except Exception:
                    pass
            else:
                print("[ERROR]", msg)

        log(f"Checking if Delta table exists at: {path}")

        # ----------------------------- #
        # Check if Delta table exists
        # ----------------------------- #
        table_exists = DeltaTable.isDeltaTable(spark, path)

        # ================================================================
        # CASE 1: Table does NOT exist → Create new Delta table
        # ================================================================
        if not table_exists:
            log("Delta table does NOT exist. Creating new Delta table...")

            try:
                df.write.format("delta").mode("overwrite").save(path)
                log("Delta table created successfully.")
                return False, {"status": "SUCCESS", "error": None}

            except Exception as e:
                err = f"Failed to create Delta table: {str(e)}\n{traceback.format_exc()}"
                log_error(err)
                raise DeltaMergeError(err)

        # ================================================================
        # CASE 2: Table exists → Perform MERGE
        # ================================================================
        log("Delta table exists. Loading table for MERGE...")

        delta_table = DeltaTable.forPath(spark, path)

        # Build MERGE condition
        merge_condition = " AND ".join([f"t.{pk} = s.{pk}" for pk in primary_keys])
        log(f"Merge condition: {merge_condition}")

        try:
            (
                delta_table.alias("t")
                .merge(
                    df.alias("s"),
                    merge_condition
                )
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )

            log("MERGE operation completed successfully.")
            return True, {"status": "SUCCESS", "error": None}

        except Exception as e:
            err = f"MERGE operation failed: {str(e)}\n{traceback.format_exc()}"
            log_error(err)
            raise DeltaMergeError(err)

    except DeltaMergeError:
        # rethrow custom errors
        raise

    except Exception as e:
        # Unexpected exceptions
        err = f"Unexpected error in merge_or_create_delta(): {str(e)}\n{traceback.format_exc()}"
        if logger:
            logger.error(err)
        else:
            print("[ERROR]", err)
        raise DeltaMergeError(err)

# COMMAND ----------

def run_pipeline(spark: SparkSession, config_dict: Dict[str, Any], logger, log_table_path: str, bookmark_mgr, folder: str, sql_client, run_date):
    # Runs the forecast integration pipeline for a given folder.
    # Loads configuration, reads required Delta tables, determines run type (initial/incremental),
    # transforms forecast data, writes results to Azure SQL and backup Delta, and logs progress/errors.
    try:
        logger.info(f"Forecast Ingestion Started for run date: {run_date}.")
        # ---------------------------------------------------------
        # 1️⃣ Validate configuration
        # ---------------------------------------------------------
        logger.info("Validating configuration sections...")

        required_sections = ["forecast", "dim_skugroup_attributes", "fact_table_name", "backup_table_path"]

        for section in required_sections:
            if not config_dict.get(section):
                msg = f"Missing configuration key: '{section}'. Please verify your YAML file."
                logger.error(msg)
                raise ValueError(msg)
            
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

            if "SKUGroup" in df_forecast.columns:
                df_forecast = df_forecast.withColumnRenamed("SKUGroup", "SKU")
                            
            dim_skugroup_attributes = read_delta("dim_skugroup_attributes")
            dim_skugroup_attributes = dim_skugroup_attributes.filter(F.col("IsCurrent") == True).select("SKUGroup","SKUGroupId")

            df_forecast = df_forecast.join(dim_skugroup_attributes, df_forecast["SKU"] == dim_skugroup_attributes["SKUGroup"], how="left")

            df_forecast = df_forecast.withColumn("RunDate", F.to_date(F.lit(run_date)))
            df_forecast = df_forecast.withColumn("FirstDateOfMonth", F.date_trunc("month", F.to_date(F.col("Date"))))
            df_forecast = df_forecast.withColumn("FirstDateOfMonth", F.to_date(F.col("FirstDateOfMonth")))
            final_df = df_forecast.withColumn("CreatedOn", F.current_timestamp()).drop("SKUGroup", "SKU")
            final_df = final_df.selectExpr("SKUGroupId","CustomerNumber","FirstDateOfMonth", "Date", "RunDate", "Sales as Forecast", "CreatedOn")
        except Exception as e:
            msg = f"Failed while reading source tables. Error: {e}"
            logger.exception(msg)
            raise RuntimeError(msg)

        try:
            primary_keys = ["SKUGroupId","CustomerNumber","FirstDateOfMonth"]
            backup_table_path = config_dict.get("backup_table_path")
            if backup_table_path is None:
                raise Exception("backup_table_path not found in config file.")
            not_first_run, result = merge_or_create_delta(spark=spark, path=get_absolute_path(backup_table_path), df=final_df, primary_keys=primary_keys, logger=logger)

            fact_table_name = config_dict.get("fact_table_name")
            if not not_first_run:
                result_stage = sql_client.insert(final_df, fact_table_name)
            else:
                result_stage = sql_client.merge(final_df, fact_table_name, primary_keys)

            if result_stage.get("status") == "SUCCESS":
                logger.info(f"✅ Successfully merged data to Fact table '{fact_table_name}'.")
            else:
                raise Exception(result_stage.get("error", "Unknown staging table write error."))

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
def main(spark, config_dict, logger, log_table_path, bookmark_path):
    try:
        forecast_path = config_dict.get("forecast", None)
        if not forecast_path:
            raise Exception("Forecast path not found in config file.")

        logger.info("Starting Forecast Integration Pipeline")

        forecast_path = get_absolute_path(forecast_path)
        bookmark_mgr = BookmarkManager(spark=spark, bookmark_path=get_absolute_path("gold: bookmark/fact_forecast_cust_num"), logger=logger)
        folders = bookmark_mgr.list_folders(forecast_path)
        pending = bookmark_mgr.get_unbookmarked_folders(folders)
        pending = sorted(pending)
        if len(pending) == 0:
            logger.warning("No new folders to process...")
        else:
            sql_client = AzureSQLClient(spark, Hostname, Database, TenantId, ClientId, ClientApplicationSecret, logger)
            
            for folder in pending:
                logger.info(f"Processing folder {folder}...")
                
                run_pipeline(spark, config_dict, logger, log_table_path, bookmark_mgr, f"{forecast_path}/{folder}", sql_client, folder)
                
                # Step 3 – Bookmark new folders
                bookmark_mgr.add_bookmarks([folder])

                # Optional – Show table
                bookmark_mgr.refresh_bookmark_table()
        logger.info("Pipeline finished.")
    except Exception as exc:
        logger.error(f"Fatal error in main: {exc}")
        traceback.print_exc()
        raise exc

# COMMAND ----------

if __name__ == "__main__":
    try:
        pipeline_id = str(uuid.uuid4())
        logger = SimpleLogger("ForecastToFactCustNum", level="DEBUG")
        logger.info("Reading config yaml file")
        yaml_reader = YamlReader(logger)
        config = yaml_reader.read_yaml(forecast_config_path)
        main(spark, config, logger, log_table_path, bookmark_path)
        current_timestamp = datetime.now().strftime("%y%m%d_%H%M%S")
        logger.save_logs(f"{models_layer_path}/log_file/{pipeline_id}_{current_timestamp}.log")
    except Exception as e:
        raise e