# Databricks notebook source
from pyspark.sql import Row

# COMMAND ----------

# MAGIC %run ./utility_classes

# COMMAND ----------

dbutils.widgets.text("config_path", "configs/gold_to_oracle_config.yaml", "Path Config YAML File")
dbutils.widgets.text("azure_key_vault_scope", "AzureKeyVaultScope", "Azure Key Vault Scope")
dbutils.widgets.text("gold_layer_path", "/Volumes/amf_dwh/data_schema/models_external", "Models Layer path")

# COMMAND ----------

config_path = dbutils.widgets.get("config_path")
azure_key_vault_scope = dbutils.widgets.get("azure_key_vault_scope")
models_layer_path = dbutils.widgets.get("gold_layer_path")
models_layer_path = models_layer_path[:-1] if models_layer_path.endswith("/") else models_layer_path

# COMMAND ----------

# Oracle JDBC config
jdbc_url = "jdbc:oracle:thin:@//10.21.38.99:1542/NJED"  #dbutils.secrets.get(scope = azure_key_vault_scope, key = "OracleUrl")
properties = {
    "user": dbutils.secrets.get(scope = azure_key_vault_scope, key = "OracleUser"),
    "password": "xxalix11",   #dbutils.secrets.get(scope = azure_key_vault_scope, key = "OraclePassword"),
    "driver": "oracle.jdbc.OracleDriver",
    "fetchsize": "20000",
    "oracle.jdbc.defaultRowPrefetch": "1000",
}

# COMMAND ----------

ClientId=dbutils.secrets.get(scope = azure_key_vault_scope, key = "AMFSQLClientId")
ClientApplicationSecret=dbutils.secrets.get(scope = azure_key_vault_scope, key = "AMFSQLClientSecret")
TenantId=dbutils.secrets.get(scope = azure_key_vault_scope, key = "AMFTenantId")
Hostname=dbutils.secrets.get(scope = azure_key_vault_scope, key = "AMFAzureSQLServer")
Database=dbutils.secrets.get(scope = azure_key_vault_scope, key = "AMFAzureSQLDatabase")

# COMMAND ----------

class ConfigError(Exception):
    pass

class QueryBuildError(Exception):
    pass

class DeltaTableError(Exception):
    pass

class SQLExecutionError(Exception):
    pass

class UnknownSourceTypeError(Exception):
    pass

# COMMAND ----------

def main(spark, config, logger, pipeline_id):
    logger.info("🔵 Starting main() for Oracle target extraction pipeline...")

    try:
        config_data = config.get("oracle_targets")
        if not config_data:
            raise ConfigError("No config data found for 'oracle_targets'.")

        logger.info(f"Found {len(config_data)} targets to process.")

        sql_client = AzureSQLClient(spark, Hostname, Database, TenantId, ClientId, ClientApplicationSecret, logger)
        df_log = None
        for target, target_conf in config_data.items():

            logger.info("\n==============================")
            logger.info(f"🔷 Processing target: {target}")
            logger.info("==============================")

            # -------------------- VALIDATION --------------------
            # Fetch once, reuse — avoids duplicate .get() calls
            source_type = target_conf.get("source_type")
            is_query = target_conf.get("is_query")

            if source_type is None:
                raise ConfigError(f"Missing 'source_type' for target '{target}'.")
            if is_query is None:
                raise ConfigError(f"Missing 'is_query' for target '{target}'.")

            logger.info(f"Source Type: {source_type}, Is Query: {is_query}")

            # -------------------- BUILD FINAL QUERY --------------------
            try:
                if is_query:
                    final_query = target_conf.get("query")
                    if not final_query:
                        raise QueryBuildError(f"Query missing for target '{target}'.")

                else:
                    table_name = target_conf.get("table_name")
                    if not table_name:
                        raise QueryBuildError(f"Table name missing for target '{target}'.")

                    where_clause = target_conf.get("where_condition")

                    if source_type == "delta":
                        path = f"{models_layer_path}/{table_name.strip()}"
                        final_query = f"SELECT * FROM DELTA.`{path}`"
                    else:
                        final_query = f"SELECT * FROM {table_name}"

                    if where_clause:
                        final_query += f" WHERE {where_clause}"

                logger.info(f"🟦 Final query prepared for {target}: {final_query}")

            except Exception as e:
                logger.error("❌ Error while building SQL query.")
                logger.error(traceback.format_exc())
                raise QueryBuildError(str(e))

            # -------------------- EXECUTE QUERY --------------------
            try:

                if source_type == "delta":
                    logger.info("🔍 Validating Delta table path...")

                    # Extract path from query
                    path = final_query.split("DELTA.`")[-1].rstrip("`")

                    if not DeltaTable.isDeltaTable(spark, path):
                        raise DeltaTableError(f"Delta table not found at path: {path}")

                    logger.info("✅ Delta table validation successful. Reading data...")
                    df = spark.sql(final_query)

                elif source_type == "table":
                    logger.info("🔌 Executing Azure SQL query...")

                    result = sql_client.fetch(query=final_query)

                    if result["status"] != "SUCCESS":
                        raise SQLExecutionError(
                            f"SQL Execution Failed for target '{target}': {result['error']}"
                        )

                    df = result["dataframe"]

                else:
                    raise UnknownSourceTypeError(
                        f"Invalid source_type '{source_type}' for target '{target}'."
                    )

                logger.info(f"✅ Dataframe loaded successfully for target {target}.")

            except Exception:
                logger.error("❌ Error during query execution.")
                logger.error(f"Final Query → {final_query}")
                logger.error(traceback.format_exc())
                raise

            # -------------------- WRITE TO ORACLE --------------------
            try:
                oc = OracleClient(spark, jdbc_url, properties, logger)

                target_table = target_conf.get("target_table_name")
                if target_table is None:
                    raise ConfigError(
                        f"Target table name not specified for target '{target}'."
                    )

                write_mode = target_conf.get("target_write_mode", "append")

                df_count = df.count()
                try:
                    if df_count > 0:
                        df = df.repartition(1)
                        insert_result = oc.insert(df, target_table, write_mode)
                        if insert_result["status"] == "SUCCESS":
                            logger.info(f"✅ {insert_result['rows_written']} records ingested into {target_table}.")
                        else:
                            raise Exception(f"Error while inserting into {target_table}: {insert_result['error']}")
                        df_log = spark.createDataFrame([Row(PipelineId=pipeline_id, Status="Success", Message="Data Is overwritten Successfully to Oracle Table", RecordsOverwritten=df_count, TargetTable=target_table, SourceQuery=final_query)])
                    else:
                        raise Exception(f"Data is empty from the Source")
                except Exception as e:
                    df_log = spark.createDataFrame([Row(PipelineId=pipeline_id, Status="Failed", Message=f"Error : {str(e)}", RecordsOverwritten=0, TargetTable=target_table if target_table else None, SourceQuery=final_query if final_query else None)])
                    raise Exception(f"Error while inserting into {target_table if target_table else None}: {e}")
                finally:
                    try:
                        if df_log:
                            df_log = df_log.withColumn("PipelineRunDateTime", F.current_timestamp())
                            sql_client.insert(df=df_log, table=target_conf.get("target_log_table", "DBO.WriteBackLogs"))
                            if result["status"] != "SUCCESS":
                                raise SQLExecutionError(f"Log Ingestion Failed for table '{target_conf.get("target_log_table", "DBO.WriteBackLogs")}': {result['error']}")
                        else:
                            raise Exception(f"Log Ingestion Failed for table '{target_conf.get("target_log_table", "DBO.WriteBackLogs")}'")
                    except Exception as e:
                        raise e                

            except Exception:
                logger.error("❌ Error during target ingestion.")
                logger.error(traceback.format_exc())
                raise

        logger.info("🟢 Completed processing all targets.")

    except Exception:
        logger.error("🔥 Pipeline failed with an exception.")
        logger.error(traceback.format_exc())
        raise

# COMMAND ----------

if __name__ == "__main__":
    try:
        pipeline_id = str(uuid.uuid4())
        logger = SimpleLogger("GoldToOracle", level="DEBUG")
        logger.info("Reading config yaml file")
        yaml_reader = YamlReader(logger)
        config = yaml_reader.read_yaml(config_path)
        main(spark, config, logger, pipeline_id)
        current_timestamp = datetime.now().strftime("%y%m%d_%H%M%S")
        logger.save_logs(f"{models_layer_path}/log_file/gold_to_oracle_{pipeline_id}_{current_timestamp}.log")
    except Exception as e:
        raise e