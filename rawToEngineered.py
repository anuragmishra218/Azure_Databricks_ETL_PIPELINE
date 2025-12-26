# Databricks notebook source
# MAGIC %run ./utility_classes

# COMMAND ----------

dbutils.widgets.text("silver_config_path", "configs/silver_main_monthly.yaml", "Path of Silver Config YAML File")
dbutils.widgets.text("raw_layer_path", "/Volumes/amf_dwh/data_schema/raw_external", "Raw Layer path")
dbutils.widgets.text("engineered_layer_path", "/Volumes/amf_dwh/data_schema/engineered_external", "Engineered Layer path")

# COMMAND ----------

silver_config_path = dbutils.widgets.get("silver_config_path")
raw_layer_path = dbutils.widgets.get("raw_layer_path")
raw_layer_path = raw_layer_path[:-1] if raw_layer_path.endswith("/") else raw_layer_path
engineered_layer_path = dbutils.widgets.get("engineered_layer_path")
engineered_layer_path = engineered_layer_path[:-1] if engineered_layer_path.endswith("/") else engineered_layer_path
log_table_path = engineered_layer_path + '/' + 'log_table'
bookmark_path = engineered_layer_path + '/' + 'bookmark'

# COMMAND ----------

# ---------------------------
# Pipeline execution
# ---------------------------
def run_pipeline(spark: SparkSession, config_dict: Dict[str, Any], logger, log_table_path, bookmark_path, yaml_reader, pipeline_id):
    try:
        sources = config_dict.get("sources", {})
        results = {}

        if not sources:
            logger.warning("No sources found in configuration.")
            return results
        
        audit_logger = AuditLogger(spark, log_table_path, logger, pipeline_id, "silver")
        
        for src_name, src_def in sources.items():
            try:
                id_ = str(uuid.uuid4())
                silver_config_present = False
                result_present = False
                silver_config_path = src_def.get("source_silver_config_path", None)
                if silver_config_path and silver_config_path != "":
                    silver_config = yaml_reader.read_yaml(silver_config_path)
                    
                    logger.info(f"Starting processing for source: {src_name}")
                    if "source_name" not in silver_config:
                        silver_config["source_name"] = src_name
                    silver_config_present = True

                    file_bm = BookmarkHandler(spark, datatype="db", bookmark_path=bookmark_path, source_name=src_name, logger=logger)

                    frw = FileReaderWriter(spark, file_bm, logger)

                    max_date = file_bm.get_max_history_timestamp()
                    end_date = datetime.now()
                    logger.info(f"max_date : {max_date}, end_date : {end_date}")
                    
                    silver_config["input"]["path"] = f'{raw_layer_path}/{silver_config["input"]["path"]}'
                    silver_config["output"]["path"] = f'{engineered_layer_path}/{silver_config["output"]["path"]}'

                    is_snapshot = silver_config.get("is_snapshot", False)
                    if is_snapshot:
                        bookmark_mgr = BookmarkManager(spark=spark, bookmark_path=f"{engineered_layer_path}/bookmark/{src_name}_files", logger=logger)
                        folders = bookmark_mgr.list_folders(silver_config["input"]["path"])
                        pending = bookmark_mgr.get_unbookmarked_folders(folders)
                        pending = sorted(pending)
                        if len(pending) == 0:
                            logger.warning("No new folders to process...")
                            result= {'status':"completed_with_errors", "row_count":0, "errors":f"No new folders to process"}
                        else:
                            for folder in pending:
                                logger.info(f"Processing folder {folder}")
                                sc = silver_config.copy()
                                sc["input"]["path"] = f'{silver_config["input"]["path"]}/{folder}'
                                sc["output"]["path"] = f'{silver_config["output"]["path"]}/{folder}'
                                processor = PipelineProcessor(spark, sc, frw, logger, end_date, max_date)
                                result = processor.run()
                                if result['status'] in ["SUCCESS", "completed_with_errors"]:
                                    if result['row_count'] > 0:
                                        # Step 3 – Bookmark new folders
                                        bookmark_mgr.add_bookmarks([folder])

                                        # Optional – Show table
                                        bookmark_mgr.refresh_bookmark_table()
                            result_present = True
                    else:
                        processor = PipelineProcessor(spark, silver_config, frw, logger, end_date, max_date)
                        result = processor.run()
                        result_present = True
                        if result['status'] in ["SUCCESS", "completed_with_errors"]:
                            if result['row_count'] > 0:
                                file_bm.append_bookmark({
                                    "id": id_,
                                    "history_timestamp": end_date
                                })
                            else:
                                logger.warning(f"Source {src_name}: No new record found. No new record written to {silver_config['output']['path']}")
                        else:
                            raise Exception(f"Error: Could not complete the process for {src_name} due to : {result['errors']}")
                    
                else:
                    logger.error(f"Error: silver_config_path is not provided for source {src_name}")
            except Exception as exc:
                msg = f"Source {src_name}: Unexpected error - {str(exc)}"
                raise Exception(msg)
            finally:
                log_entry = {
                        "id": id_,
                        "source_name": src_name if silver_config_present else None,
                        "source_read_path": silver_config["input"]["path"] if silver_config_present else None,
                        "target_write_path": silver_config["output"]["path"] if silver_config_present else None,
                        "status": result["status"] if result_present else None,
                        "comment": f"Read {result["row_count"] if result_present else 0} records. Below are errors if any: \n {result['errors'] if result_present else 'No new Record'}"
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
        logger = SimpleLogger("bronzeToSilver", level="DEBUG")
        logger.info("Reading config yaml file")
        yaml_reader = YamlReader(logger)
        config = yaml_reader.read_yaml(silver_config_path)
        main(spark, config, logger, log_table_path, bookmark_path, yaml_reader, pipeline_id)
        current_timestamp = datetime.now().strftime("%y%m%d_%H%M%S")
        logger.save_logs(f"{engineered_layer_path}/log_file/{pipeline_id}_{current_timestamp}.log")
    except Exception as e:
        raise e