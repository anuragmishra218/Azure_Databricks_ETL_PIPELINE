# Databricks notebook source
# MAGIC %run ./utility_classes

# COMMAND ----------

dbutils.widgets.text("alert_config_path", "configs/alert_config.yaml", "Path of Gold Config YAML File")
dbutils.widgets.text("scopeName", "AzureKeyVaultScope", "Azure Vault Secret Key Scope")
dbutils.widgets.text("models_layer_path", "/Volumes/amf_dwh/data_schema/models_external", "Models Layer path")

# COMMAND ----------

alert_config_path = dbutils.widgets.get("alert_config_path")
scopeName = dbutils.widgets.get("scopeName")
models_layer_path = dbutils.widgets.get("models_layer_path")
models_layer_path = models_layer_path[:-1] if models_layer_path.endswith("/") else models_layer_path

# COMMAND ----------

# ---------------------------
# Pipeline execution
# ---------------------------
def run_pipeline(spark: SparkSession, config_dict: Dict[str, Any], logger):
    try:
        dimensions = config_dict.get("dimensions", None)
        if not dimensions:
            raise Exception("No dimensions found in configuration.")

        main_function = config_dict.get("main_function", None)
        if not main_function:
            raise Exception("No main_function found in configuration.")

        market_share_function = config_dict.get("market_share_function", None)
        if not market_share_function:
            raise Exception("No market_share_function found in configuration.")

        df_result = None

        ClientId=dbutils.secrets.get(scope = scopeName, key = "AMFSQLClientId")
        ClientApplicationSecret=dbutils.secrets.get(scope = scopeName, key = "AMFSQLClientSecret")
        TenantId=dbutils.secrets.get(scope = scopeName, key = "AMFTenantId")
        Hostname=dbutils.secrets.get(scope = scopeName, key = "AMFAzureSQLServer")
        Database=dbutils.secrets.get(scope = scopeName, key = "AMFAzureSQLDatabase")
        sql_client = AzureSQLClient(spark, Hostname, Database, TenantId, ClientId, ClientApplicationSecret, logger)

        i = 1
        logger.info(f"Starting Alert processing")
        query_main = f"SELECT * FROM {main_function}({config_dict.get("accuracy_threshold", None)}, {config_dict.get("confidence_threshold", None)})"
        query_market = f"SELECT * FROM {market_share_function}()"
        try:
            fact_query_result = sql_client.fetch(query=query_main)
            if fact_query_result["status"] == "SUCCESS":
                df_final = fact_query_result["dataframe"]
                # Get current date
                current_date = date.today()

                # Get first day of current month
                first_day_current_month = current_date.replace(day=1)

                # Compute target months
                target_month_plus_3 = first_day_current_month + relativedelta(months=3)
                target_month_minus_8 = first_day_current_month - relativedelta(months=12)

                # Filter DataFrame for only those two month values
                df_final = df_final.filter(
                    (F.col("FirstDateOfMonth") <= F.lit(target_month_plus_3)) &
                    (F.col("FirstDateOfMonth") >= F.lit(target_month_minus_8))
                ).dropna(subset=["DimensionValue"])
            else:
                raise Exception(f"Error fetching data from SQL: {fact_query_result['error']}")
        except Exception as e:
            raise e

        try:
            ms_query_result = sql_client.fetch(query=query_market)
            if ms_query_result["status"] == "SUCCESS":
                df_ms = ms_query_result["dataframe"]
                df_ms = df_ms.filter(df_ms["MarketSharePct"] > config_dict.get("market_share_threshold", 0.2))
                #display(df_ms)
            else:
                raise Exception(f"Error fetching data from SQL: {ms_query_result['error']}")
        except Exception as e:
            raise

        for dim in dimensions:
            logger.info(f"Calculation Alerts for Dimension : {dim}")
            df_final_temp = df_final.filter(F.lower(df_final["Dimension"]) == dim)
            df_ms_temp = df_ms.filter(F.lower(df_ms["DimensionType"]) == dim)

            df_fact = df_final_temp.join(df_ms_temp, df_final_temp["DimensionValue"] == df_ms_temp["ElementName"], "inner")
            
            df_fact_pandas = df_fact.toPandas()
            rule_engine = RuleAndNotificationPandas(df_fact=df_fact_pandas, config=config_dict, dimension_column="DimensionValue")
            alerts_df = rule_engine.get_rules()
            alerts_df = spark.createDataFrame(alerts_df)
            alerts_df = alerts_df.withColumn("dimension", F.lit(dim))
            if i == 1:
                df_result = alerts_df
            else:
                df_result = df_result.union(alerts_df)
            i = i + 1
            logger.info(f"Completed Alert processing for dimension: {dim}")

        if df_result:
            output = config_dict.get("output", None)
            if not output:
                raise Exception("No output found in configuration.")

            df_result = rank_alerts_by_severity(df_result, logger)

            write_result = sql_client.insert(df=df_result, table=f'{output.get("schema_name","DBO")}.{output.get("table_name", "AlertNotifications")}', mode="overwrite")

            if write_result["status"] == "SUCCESS":
                logger.info(f"Alerts written to {output.get('schema_name')}.{output.get('table_name')}")
            else:
                raise Exception(f"Error writing to SQL: {write_result['error']}")
        else:
            logger.info("No alerts found.")
        
    except Exception as exc:
        raise exc

# COMMAND ----------

# ---------------------------
# Main function
# ---------------------------
def main(spark, config_dict, logger):
    try:
        logger.info("Starting Alert Pipeline")

        results = run_pipeline(spark, config_dict, logger)

        logger.info("Alert Pipeline finished.")
    except Exception as exc:
        logger.error(f"Fatal error in main: {exc}")
        traceback.print_exc()
        raise exc

# COMMAND ----------

if __name__ == "__main__":
    try:
        logger = SimpleLogger("silverToGold", level="DEBUG")
        logger.info("Reading config yaml file")
        yaml_reader = YamlReader(logger)
        config = yaml_reader.read_yaml(alert_config_path)
        main(spark, config, logger)
        current_timestamp = datetime.now().strftime("%y%m%d_%H%M%S")
        logger.save_logs(f"{models_layer_path}/log_file/alert_logs_{current_timestamp}.log")
    except Exception as e:
        raise e