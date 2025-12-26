# Databricks notebook source
# MAGIC %run ./utility_classes

# COMMAND ----------

dbutils.widgets.text("gold_config_path", "configs/gold_main_monthly.yaml", "Path of Gold Config YAML File")
dbutils.widgets.text("scopeName", "AzureKeyVaultScope", "Azure Vault Secret Key Scope")
dbutils.widgets.text("raw_layer_path", "/Volumes/amf_dwh/data_schema/raw_external", "Raw Layer path")
dbutils.widgets.text("engineered_layer_path", "/Volumes/amf_dwh/data_schema/engineered_external", "Engineered Layer path")
dbutils.widgets.text("models_layer_path", "/Volumes/amf_dwh/data_schema/models_external", "Models Layer path")

# COMMAND ----------

gold_config_path = dbutils.widgets.get("gold_config_path")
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

def run_read_pipeline(pipeline, max_date, end_date):
    try:
        # Run pipeline
        pipeline.read_sources(start_date=max_date, end_date=end_date)
        pipeline.apply_transformations()
        pipeline.create_hash_column()
        pipeline.scd_type_2_columns()
        df = pipeline.get_final_dataframe()
        return df
    except Exception as exc:
        import traceback
        traceback.print_exc()
        raise exc

# COMMAND ----------

# ---------------------------
# Pipeline execution
# ---------------------------
def run_pipeline(spark: SparkSession, config_dict: Dict[str, Any], logger, log_table_path, bookmark_path, yaml_reader, pipeline_id):
    try:
        sources = config_dict.get("sources", {})
        results = {}

        if not sources:
            raise Exception("No sources found in configuration.")
        
        audit_logger = AuditLogger(spark, log_table_path, logger, pipeline_id, "gold")
        
        for src_name, src_def in sources.items():
            try:
                is_gold_config_created = False
                is_write_result_created = False
                pending = None
                bookmark_mgr = None
                
                source_gold_config_path = src_def.get("source_gold_config_path", None)
                if source_gold_config_path and source_gold_config_path != "":
                    gold_config = yaml_reader.read_yaml(source_gold_config_path)
                    is_gold_config_created = True
                    id_ = str(uuid.uuid4())
                    logger.info(f"Starting processing for source: {src_name}")
                    if "source_name" not in gold_config:
                        gold_config["source_name"] = src_name

                    
                    table_name = f'{gold_config["data_warehouse_output"]["schema_name"]}.{gold_config["data_warehouse_output"]["table_name"]}'
                    scd_2_applicable = gold_config["scd_2_applicable"]
                    file_bm = BookmarkHandler(spark, datatype="db", bookmark_path=bookmark_path, source_name=src_name, logger=logger)
                    max_date = file_bm.get_max_history_timestamp()
                    end_date = datetime.now()
                    end_date_str = end_date.strftime("%Y_%m_%d")

                    is_snapshot = gold_config.get("is_snapshot", False)
                    if is_snapshot:
                        bookmark_mgr = BookmarkManager(spark=spark, bookmark_path=f"{models_layer_path}/bookmark/{src_name}_files", logger=logger)
                        folders = bookmark_mgr.list_folders(f"{engineered_layer_path}/{gold_config['sources']['snapshot_data'].split(':', 1)[1].strip()}")
                        pending = bookmark_mgr.get_unbookmarked_folders(folders)
                        pending = sorted(pending)
                        if len(pending) == 0:
                            logger.warning("No new folders to process...")
                            df = None
                        else:
                            logger.info(f"Processing folder: {pending[0]}")
                            pipeline = GoldReader(gold_config, spark, logger, raw_layer_path, engineered_layer_path, models_layer_path, pending[0])
                            df = run_read_pipeline(pipeline, max_date, end_date)
                            for folder in pending[1:]:
                                logger.info(f"Processing folder: {folder}")
                                pipeline = GoldReader(gold_config, spark, logger, raw_layer_path, engineered_layer_path, models_layer_path, folder)
                                df = df.unionByName(run_read_pipeline(pipeline, max_date, end_date))
                    else:
                        pipeline = GoldReader(gold_config, spark, logger, raw_layer_path, engineered_layer_path, models_layer_path)
                        df = run_read_pipeline(pipeline, max_date, end_date) 

                    primary_keys=gold_config.get("primary_keys", None)
                    row_count = df.count() if df else 0
                    logger.info(f"row count: {row_count}")
                    if row_count > 0:

                        ClientId=dbutils.secrets.get(scope = scopeName, key = "AMFSQLClientId")
                        ClientApplicationSecret=dbutils.secrets.get(scope = scopeName, key = "AMFSQLClientSecret")
                        TenantId=dbutils.secrets.get(scope = scopeName, key = "AMFTenantId")
                        Hostname=dbutils.secrets.get(scope = scopeName, key = "AMFAzureSQLServer")
                        Database=dbutils.secrets.get(scope = scopeName, key = "AMFAzureSQLDatabase")
                        id_column = gold_config.get("id_column", "_id")
                        gold_config["gold_layer_output"]["path"] = f'{models_layer_path}/{gold_config["gold_layer_output"]["path"]}'
                        is_upsert = True
                        try:
                            is_upsert = gold_config["gold_layer_output"]["is_upsert"]
                        except Exception:
                            pass
                        
                        if gold_config["gold_layer_output"]["mode"].lower() == "overwrite":
                            df_insert = df
                            df_update = df.limit(0)
                            max_row_id = 0
                        else:
                            comparator = DeltaTableComparator(spark, logger, scd_2_applicable, id_column, is_upsert)                        
                            df_insert, df_update, max_row_id = comparator.compare_and_prepare(df1=df, df2_path=gold_config["gold_layer_output"]["path"], primary_keys=primary_keys, hash_column=gold_config.get("hash_column_details", {}).get("name", None))

                        if scd_2_applicable:
                            df_insert = df_insert.unionByName(df_update)

                        try:
                            df_insert = df_insert.coalesce(200)
                        except Exception:
                            pass

                        # Add row_id safely
                        try:
                            insert_window = Window.orderBy(F.lit(1))
                            df_insert = df_insert.withColumn(id_column, F.row_number().over(insert_window) + F.lit(max_row_id))
                        except Exception:
                            df_insert = df_insert.withColumn(id_column, (F.monotonically_increasing_id() + F.lit(max_row_id)).cast(LongType()))

                        sql_ingestion = gold_config.get("gold_layer_output", {}).get("sql_ingestion", True)
                        if sql_ingestion:
                            sql_client = AzureSQLClient(spark, Hostname, Database, TenantId, ClientId, ClientApplicationSecret, logger)
                            sql_writer = GoldSQLWriter(spark, logger, sql_client)
                            
                            sql_result = sql_writer.write_to_gold(df_insert, df_update, table_name, gold_config.get("primary_keys"), scd_2_applicable, gold_config["gold_layer_output"]["mode"].lower())
                            logger.info(f"sql_result: {sql_result}")
                        else:
                            sql_result = {"status": "SUCCESS"}
                            logger.info(f"Skipping Azure SQL ingestion for {src_name}")
                            
                        if sql_result["status"] == "SUCCESS":
                            writer = GoldDeltaWriter(spark, logger)
                            table_path = gold_config["gold_layer_output"]["path"]
                            result = writer.write_to_gold(df_insert, df_update, table_path, gold_config.get("primary_keys", []), scd_2_applicable, gold_config["gold_layer_output"]["mode"].lower())
                            if result["status"] == "SUCCESS":
                                logger.info(f"SUCCESSfully ingested data to Gold layer for {src_name}")
                                if file_bm is not None:
                                    try:
                                        file_bm.append_bookmark({"id": id_, "history_timestamp": end_date})
                                        if is_snapshot:
                                            bookmark_mgr.add_bookmarks(pending)
                                    except Exception:
                                        raise Exception("Failed to append bookmark after SUCCESSful ingestion.")
                                else:
                                    raise Exception("Failed to append bookmark as bookmark object is None.")
                            else:
                                logger.info(f"Rollback result: {sql_writer._rollback_transaction(table_name)}")
                            is_write_result_created = True
                        else:
                            raise Exception(f"Error: Could not complete the process for {src_name}: {sql_result["message"]}")
                    else:
                        logger.warning(f"Error: Row count is 0 for {src_name}")
                else:
                    raise Exception(f"Error: source_gold_config_path is not provided for source {src_name}")
            except Exception as exc:
                msg = f"Source {src_name}: Unexpected error - {str(exc)}"
                logger.error(msg)
                raise Exception(msg)
            finally:
                if is_gold_config_created:
                    source_names = gold_config["sources"]
                else:
                    source_names = None
                log_entry = {
                        "id": id_,
                        "source_details": source_names,
                        "target_write_path": gold_config["gold_layer_output"]["path"] if is_gold_config_created else None,
                        "target_mode": gold_config["gold_layer_output"]["mode"] if is_gold_config_created else None,
                        "schema_name": gold_config["data_warehouse_output"]["schema_name"] if is_gold_config_created else None,
                        "table_name": f'{gold_config["data_warehouse_output"]["schema_name"]}.{gold_config["data_warehouse_output"]["table_name"]}' if is_gold_config_created else None,
                        "target_type": gold_config["target_type"] if is_gold_config_created else None,
                        "scd_2_applicable": str(gold_config["scd_2_applicable"]) if is_gold_config_created else None,
                        "status": result["status"] if is_write_result_created else "failed",
                        "Total_records_inserted": result["records_insert_count"] if is_write_result_created else 0,
                        "Total_records_updated": result["records_update_count"] if is_write_result_created else 0,
                        "comment": result['message'] if is_write_result_created else None
                    }
                audit_logger.log(log_entry)
            
    except Exception as exc:
        msg = f"Source {src_name}: Unexpected error - {exc}"
        logger.error(msg)
        traceback.print_exc()
        raise exc

# COMMAND ----------

# ---------------------------
# Main function
# ---------------------------
def main(spark, config_dict, logger, log_table_path, bookmark_path, yaml_reader, pipeline_id):
    try:
        logger.info("Starting ETL Pipeline")

        results = run_pipeline(spark, config_dict, logger, log_table_path, bookmark_path, yaml_reader, pipeline_id)

        logger.info("Pipeline finished.")
    except Exception as exc:
        logger.error(f"Fatal error in main: {exc}")
        traceback.print_exc()
        raise exc

# COMMAND ----------

if __name__ == "__main__":
    try:
        pipeline_id = str(uuid.uuid4())
        logger = SimpleLogger("silverToGold", level="DEBUG")
        logger.info("Reading config yaml file")
        yaml_reader = YamlReader(logger)
        config = yaml_reader.read_yaml(gold_config_path)
        main(spark, config, logger, log_table_path, bookmark_path, yaml_reader, pipeline_id)
        current_timestamp = datetime.now().strftime("%y%m%d_%H%M%S")
        logger.save_logs(f"{models_layer_path}/log_file/{pipeline_id}_{current_timestamp}.log")
    except Exception as e:
        raise e