# Databricks notebook source
# MAGIC %run ./utility_classes

# COMMAND ----------

dbutils.widgets.text("raw_read_and_write_config_yaml_file_path", "configs/bronze_config_monthly.yaml", "Path of Read & Write Config YAML File for load data from source to raw")
dbutils.widgets.text("raw_layer_path", "/Volumes/amf_dwh/data_schema/raw_external", "Raw Layer path")

# COMMAND ----------

raw_config_path = dbutils.widgets.get("raw_read_and_write_config_yaml_file_path")
raw_layer_path = dbutils.widgets.get("raw_layer_path")
raw_layer_path = raw_layer_path[:-1] if raw_layer_path.endswith("/") else raw_layer_path
log_table_path = raw_layer_path + '/' + 'outbound/log_table'
bookmark_path = raw_layer_path + '/' + 'outbound/bookmark'

# COMMAND ----------

# Oracle JDBC config
jdbc_url = dbutils.secrets.get(scope = "AzureKeyVaultScope", key = "OracleUrl")
properties = {
    "user": dbutils.secrets.get(scope = "AzureKeyVaultScope", key = "OracleUser"),
    "password": dbutils.secrets.get(scope = "AzureKeyVaultScope", key = "OraclePassword"),
    "driver": "oracle.jdbc.OracleDriver",
    "fetchsize": "20000",
    "oracle.jdbc.defaultRowPrefetch": "1000",
}

# COMMAND ----------

# ---------------------------
# Pipeline execution
# ---------------------------
def run_pipeline(spark: SparkSession, config_dict: Dict[str, Any], logger, log_table_path, bookmark_path, pipeline_id):
    try:

        sources = config_dict.get("sources", {})
        results = {}

        if not sources:
            logger.warning("No sources found in configuration.")
            return results
        
        audit_logger = AuditLogger(spark, log_table_path, logger, pipeline_id)
        
        for src_name, src_def in sources.items():
            try:
                src_cfg_present = False
                write_result_present = False
                id_ = str(uuid.uuid4())
                end_date = datetime.now()
                logger.info(f"Starting processing for source: {src_name}")
                src_cfg = src_def.get("source_config", {})
                # inject source_name from key if not present
                if "source_name" not in src_cfg:
                    src_cfg["source_name"] = src_name

                src_cfg_present = True
                tgt_cfg = src_def.get("target_config", {})
                tgt_cfg['path'] = f"{raw_layer_path}/{tgt_cfg['path']}"
                file_bm = BookmarkHandler(spark, datatype=src_cfg["source_type"], bookmark_path=bookmark_path, source_name=src_cfg["source_name"], logger=logger)

                frw = FileReaderWriter(spark, file_bm, logger)
                
                if src_cfg["source_type"] == "file":
                    src_cfg["path"] = f'{raw_layer_path}/{src_cfg["path"]}'                  
                    read_result = frw.read_files(directory_path = src_cfg["path"], format_ = src_cfg["format"], options = src_cfg["options"])

                elif src_cfg["source_type"] == "api":
                    try:
                        api_client = APILoader(spark, logger)                    
                        read_result = {}
                        if src_cfg["format"].lower() == 'weather':

                            max_date = file_bm.get_max_history_timestamp()
                            max_date_only = max_date.strftime("%Y-%m-%d") if max_date else src_cfg.get("defualt_start_date", None)
                            read_result['dataframe'] = api_client.load_api_data(api_type="weather", latitude=src_cfg.get("latitude", 24.7136), longitude=src_cfg.get("longitude", 46.6753), start_date= max_date_only)
                            read_result["status"] = "SUCCESS"

                        elif src_cfg["format"].lower() == 'cpi':
                            read_result['dataframe'] = api_client.load_api_data(api_type="cpi", api_token=dbutils.secrets.get(scope = "AzureKeyVaultScope", key = src_cfg["secret_keys"]["token_name"]))
                            read_result["status"] = "SUCCESS"
                        else:
                            raise Exception(f"Unsupported source format: {src_cfg['format']}")
                    except Exception as e:
                        read_result = {"status": "failed", "error": str(e)}
                        raise 

                else:                    
                    if src_cfg["format"].lower() == 'oracle':
                        end_date = datetime.now() + timedelta(hours=5, minutes=30)
                        oracle_client = OracleClient(spark, jdbc_url, properties, logger)
                        # Fetch table
                        read_result = oracle_client.fetch(table=src_cfg["table_name"], partition_column=src_cfg.get("partition_column", None), lower_bound=src_cfg.get("lower_bound", None), upper_bound=src_cfg.get("upper_bound", None), num_partitions=src_cfg.get("num_partitions", None))

                    else:
                        raise Exception(f"Unsupported format: {src_cfg['format']}")

                if read_result["status"] == "SUCCESS":
                    df = read_result["dataframe"]
                    is_timestamp_incremental = src_cfg.get("is_timestamp_incremental", True)
                    if src_cfg["source_type"] == "db" and "history_column" in src_cfg:
                        max_date = file_bm.get_max_history_timestamp()
                        history_col = src_cfg["history_column"]
                        hist_ts_col = F.to_timestamp(F.col(history_col))
                        hist_date_col = F.to_date(F.col(history_col))                 
                        if max_date:
                            if is_timestamp_incremental:
                                df = df.filter((hist_ts_col > F.lit(max_date)) & (hist_ts_col <= F.lit(end_date)))
                            else:
                                start_date = max_date.date()
                                end_date_only = end_date.date()
                                df = df.filter((hist_date_col >= F.lit(start_date)) & (hist_date_col <= F.lit(end_date_only)))
                        else:
                            if is_timestamp_incremental:
                                df = df.filter(hist_ts_col <= F.lit(end_date))
                            else:
                                df = df.filter(hist_date_col <= F.lit(end_date.date()))

                    df_count = df.count()

                    logger.info(f"Dataframe count: {df_count}")

                    if df_count > 0:
                        
                        transformer = DataFrameTransformer(df, logger)
                        df = transformer.lower_case_column_names()
                        df = transformer.remove_special_characters_in_column_names()
                        df = transformer.add_column("created_on", F.current_timestamp())
                        is_snapshot = src_cfg.get("is_snapshot", False)

                        
                        write_result = frw.write_data(df, target_cfg=tgt_cfg, id_=id_, is_snapshot=is_snapshot)
                        write_result_present = True
                        if src_cfg["source_type"] in ["db", "api"]:
                            file_bm.append_bookmark({"id": id_, "history_timestamp": end_date})
                        else:
                            for f in read_result['processed_files']:
                                file_bm.append_bookmark({"id": id_, "file_name": f})
                    else:
                        logger.warning(f"Source {src_name}: No new data found")
                elif read_result["status"] in ["NO_FILES", "NO_NEW_FILES"]:
                    logger.warning(f"Source {src_name}: No data or new data found")
                else:
                    raise Exception(f"Source {src_name}: Failed to read data - {read_result['error']}")

                if write_result_present == False:
                    write_result = { "status": "failed", "errors": "No new Data Found"}
            except Exception as exc:
                msg = f"Source {src_name}: Unexpected error - {str(exc)}"
                raise Exception(msg)
            finally:
                log_entry = {
                        "id": id_,
                        "source_name": src_name,
                        "source_file_type": src_cfg["source_type"] if src_cfg_present else None,
                        "source_file_format": src_cfg["format"] if src_cfg_present else None,
                        "source_read_path": (src_cfg.get("url") or src_cfg.get("path") or src_cfg.get("table_name")) if src_cfg_present else None,
                        "target_write_path": tgt_cfg["path"] if write_result_present else None,
                        "status": write_result["status"] if write_result_present else "Failed",
                        "target_write_mode": tgt_cfg["mode"] if write_result_present else None,
                        "target_write_type": "delta",
                        "target_partition_type": (tgt_cfg["partition_by"] if "partition_by" in tgt_cfg else None) if write_result_present else None,
                        "comment": f"Read {df_count if write_result_present else 0} records. Below are errors if any: \n {write_result['errors'] if write_result_present else 'No new record'}"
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
def main(spark, config_dict, logger, log_table_path, bookmark_path, pipeline_id):
    try:
        logger.info("Starting ETL Pipeline")

        results = run_pipeline(spark, config_dict, logger, log_table_path, bookmark_path, pipeline_id)

        logger.info("Pipeline finished.")
    except Exception as exc:
        logger.error(f"Fatal error in main: {exc}")
        traceback.print_exc()
        raise exc

# COMMAND ----------

if __name__ == "__main__":
    try:
        pipeline_id = str(uuid.uuid4())
        #logger = setup_global_logger()
        logger = SimpleLogger("sourceToBronze", level="DEBUG")

        logger.info("Reading config yaml file")
        yaml_reader = YamlReader(logger)
        config = yaml_reader.read_yaml(raw_config_path)

        main(spark, config, logger, log_table_path, bookmark_path, pipeline_id)
        current_timestamp = datetime.now().strftime("%y%m%d_%H%M%S")
        logger.save_logs(f"{raw_layer_path}/outbound/log_file/{pipeline_id}_{current_timestamp}.log")
    except Exception as e:
        raise e