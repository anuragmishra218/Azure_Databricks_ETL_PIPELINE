# Databricks notebook source
# MAGIC %run ./utility_classes

# COMMAND ----------

dbutils.widgets.text("input_csv_path", "configs/jobs/etl_job_pipeline_input.csv", "Input CSV File path")

# COMMAND ----------

input_csv_path = dbutils.widgets.get("input_csv_path")

# COMMAND ----------

dbutils = DBUtils(spark)

# COMMAND ----------

if __name__ == "__main__":
    orchestrator = DatabricksWorkflowOrchestrator(
        csv_path=input_csv_path,
        token_scope="AzureKeyVaultScope",
        token_key="databricks-token"
    )

    # Create or update all jobs
    orchestrator.execute()

    # To delete all jobs listed in CSV
    # orchestrator.execute(delete=True)