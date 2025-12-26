# Databricks notebook source
from pyspark.sql import Row

# COMMAND ----------

# MAGIC %run ./utility_classes

# COMMAND ----------

dbutils.widgets.text("config_path", "configs/azure_to_adls_config.yaml", "Path Config YAML File")
dbutils.widgets.text("azure_key_vault_scope", "AzureKeyVaultScope", "Azure Key Vault Scope")
dbutils.widgets.text("gold_layer_path", "/Volumes/amf_dwh/data_schema/models_external", "Models Layer path")

# COMMAND ----------

config_path = dbutils.widgets.get("config_path")
azure_key_vault_scope = dbutils.widgets.get("azure_key_vault_scope")
models_layer_path = dbutils.widgets.get("gold_layer_path")
models_layer_path = models_layer_path[:-1] if models_layer_path.endswith("/") else models_layer_path

# COMMAND ----------

ClientId=dbutils.secrets.get(scope = azure_key_vault_scope, key = "AMFSQLClientId")
ClientApplicationSecret=dbutils.secrets.get(scope = azure_key_vault_scope, key = "AMFSQLClientSecret")
TenantId=dbutils.secrets.get(scope = azure_key_vault_scope, key = "AMFTenantId")
Hostname=dbutils.secrets.get(scope = azure_key_vault_scope, key = "AMFAzureSQLServer")
Database=dbutils.secrets.get(scope = azure_key_vault_scope, key = "AMFAzureSQLDatabase")

# COMMAND ----------

def pipeline(spark, source, src_config, logger, pipeline_id):
    try:
        logger.info(f"🔷 Processing source: {source}")
        sql_client = AzureSQLClient(spark, Hostname, Database, TenantId, ClientId, ClientApplicationSecret, logger)
        df_log = None
        source_config = src_config.get("source_config", None)
        if source_config is None:
            raise ConfigError(f"Missing 'source_config' for source '{source}'.")

        target_config = src_config.get("target_config", None)
        if target_config is None:
            raise ConfigError(f"Missing 'target_config' for source '{source}'.")

        query = source_config.get("query", None)
        if query is None:
            raise ConfigError(f"Missing 'query' for source '{source}'.")

        path = target_config.get("path", None)
        if path is None:
            raise ConfigError(f"Missing 'path' for source '{source}'.")

        path = f"{models_layer_path}/{path.strip()}"

        mode = target_config.get("mode", "append")
        options = target_config.get("options", None)

        result = sql_client.fetch(query=query)

        if result["status"] != "SUCCESS":
            raise Exception(f"SQL Execution Failed for target '{target}': {result['error']}")
        df = result["dataframe"]
        df_count = df.count()
        writer = df.write.format("delta").mode(mode)

        if options.get("partition_by", None):
            partition_by = options["partition_by"]
            writer = writer.partitionBy(partition_by)
        else:
            partition_by = ""

        # write
        writer.save(path)
        df_log = spark.createDataFrame([Row(PipelineId=pipeline_id, Status="Success", Message="Data Is overwritten Successfully to ADLS", RecordsOverwritten=df_count, TargetPath=path, SourceQuery=query, Mode=mode, Partition_By=partition_by)])
    except Exception as e:
        logger.error("🔥 Pipeline failed with an exception.")
        logger.error(traceback.format_exc())
        df_log = spark.createDataFrame([Row(PipelineId=pipeline_id, Status="Failed", Message=f"Error : {str(e)}", RecordsOverwritten=0, TargetPath=path, SourceQuery=query, Mode=mode, Partition_By=partition_by)])
        raise
    finally:
            try:
                if df_log:
                    df_log = df_log.withColumn("PipelineRunDateTime", F.current_timestamp())
                    df_log.write.format("delta").mode("append").save(f"{models_layer_path}/bookmark/azure_to_adls")
            except Exception as e:
                raise e

# COMMAND ----------

def main(spark, config, logger, pipeline_id):
    logger.info("🔵 Starting main() for Azure SQL to Adls pipeline...")

    try:
        config  = config.get("sources", None)
        if not config:
            raise ConfigError("No config data found for 'sources'.")

        logger.info(f"Found {len(config)} sources to process.")

        for source, source_conf in config.items():
            pipeline(spark, source, source_conf, logger, pipeline_id)

        logger.info("🟢 Completed processing all targets.")

    except Exception:
        logger.error("🔥 Pipeline failed with an exception.")
        logger.error(traceback.format_exc())
        raise

# COMMAND ----------

if __name__ == "__main__":
    try:
        pipeline_id = str(uuid.uuid4())
        logger = SimpleLogger("AzureToAdls", level="DEBUG")
        logger.info("Reading config yaml file")
        yaml_reader = YamlReader(logger)
        config = yaml_reader.read_yaml(config_path)
        main(spark, config, logger, pipeline_id)
        current_timestamp = datetime.now().strftime("%y%m%d_%H%M%S")
        logger.save_logs(f"{models_layer_path}/log_file/azure_to_adls_{pipeline_id}_{current_timestamp}.log")
    except Exception as e:
        raise e