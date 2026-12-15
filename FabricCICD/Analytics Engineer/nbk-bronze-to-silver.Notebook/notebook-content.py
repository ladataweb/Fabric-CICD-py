# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

# ============================================================
# CONFIGURATION
# ============================================================

# full_table_path = f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/{lakehouse_id}/Tables"
# Writing comment to test changes live event !!! it's now!!!

# Source Lakehouse 
SOURCE_WORKSPACE_ID = notebookutils.variableLibrary.get("$(/**/VariablesCICD/workspace-env)")
SOURCE_LAKEHOUSE_ID = notebookutils.variableLibrary.get("$(/**/VariablesCICD/lk-bronze-id)")

# Destination Warehouse
TARGET_WORKSPACE_ID = notebookutils.variableLibrary.get("$(/**/VariablesCICD/workspace-env)")
TARGET_WAREHOUSE_ID = notebookutils.variableLibrary.get("$(/**/VariablesCICD/dw-silver-id)")
TARGET_WAREHOUSE_NAME = "Silver"

# Copy configuration
SOURCE_SCHEMA = "adworks"
TARGET_SCHEMA = "adworks"

# Write behavior:
# overwrite = Replace existing table data
# append    = Append data to existing table
# errorifexists = Fail if the table already exists
WRITE_MODE = "overwrite"

# OneLake endpoint
ONELAKE_ENDPOINT = "onelake.dfs.fabric.microsoft.com"

print("Configuration loaded successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# SOURCE LAKEHOUSE PATH
# ============================================================

SOURCE_SCHEMA_PATH = (
    f"abfss://{SOURCE_WORKSPACE_ID}"
    f"@{ONELAKE_ENDPOINT}/"
    f"{SOURCE_LAKEHOUSE_ID}/"
    f"Tables/{SOURCE_SCHEMA}"
)

print(f"Source schema path: {SOURCE_SCHEMA_PATH}")


# ============================================================
# DISCOVER DELTA TABLES
# ============================================================

from pyspark.sql import functions as F

from py4j.java_gateway import java_import

# Hadoop filesystem
hadoop_conf = spark._jsc.hadoopConfiguration()

schema_path = spark._jvm.org.apache.hadoop.fs.Path(
    SOURCE_SCHEMA_PATH
)

fs = schema_path.getFileSystem(hadoop_conf)

# Validate source schema folder
if not fs.exists(schema_path):
    raise Exception(
        f"Source schema path does not exist: {SOURCE_SCHEMA_PATH}"
    )

# List directories inside the schema
table_statuses = fs.listStatus(schema_path)

SOURCE_TABLES = []

for status in table_statuses:

    if status.isDirectory():

        table_name = status.getPath().getName()

        table_path = status.getPath().toString()

        delta_log_path = (
            f"{table_path}/_delta_log"
        )

        # Only consider valid Delta tables
        if fs.exists(
            spark._jvm.org.apache.hadoop.fs.Path(
                delta_log_path
            )
        ):

            SOURCE_TABLES.append({
                "table_name": table_name,
                "table_path": table_path
            })


# Sort tables for consistent execution
SOURCE_TABLES = sorted(
    SOURCE_TABLES,
    key=lambda x: x["table_name"].lower()
)

if not SOURCE_TABLES:
    raise Exception(
        f"No Delta tables found in schema {SOURCE_SCHEMA}"
    )

print(f"Number of tables discovered: {len(SOURCE_TABLES)}")

for table in SOURCE_TABLES:
    print(
        f"{table['table_name']} -> {table['table_path']}"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# FABRIC WAREHOUSE CONNECTOR
# ============================================================

from com.microsoft.spark.fabric.Constants import Constants

# Configure the target Warehouse
WAREHOUSE_OPTIONS = {
    Constants.WorkspaceId: TARGET_WORKSPACE_ID,
    Constants.DatawarehouseId: TARGET_WAREHOUSE_ID
}

print("Warehouse connector configured")
print(f"Target Warehouse: {TARGET_WAREHOUSE_NAME}")
print(f"Target Schema: {TARGET_SCHEMA}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# COPY LAKEHOUSE TABLES TO WAREHOUSE
# ============================================================

from datetime import datetime

execution_results = []

for table in SOURCE_TABLES:

    table_name = table["table_name"]
    source_path = table["table_path"]

    target_table = (
        f"{TARGET_WAREHOUSE_NAME}."
        f"{TARGET_SCHEMA}."
        f"{table_name}"
    )

    print("=" * 80)
    print(f"Processing table: {table_name}")
    print(f"Source: {source_path}")
    print(f"Target: {target_table}")

    start_time = datetime.now()

    try:

        # --------------------------------------------
        # 1. Read source Delta table
        # --------------------------------------------

        df = (
            spark.read
            .format("delta")
            .load(source_path)
        )

        # --------------------------------------------
        # 2. Get source metadata
        # --------------------------------------------

        columns_count = len(df.columns)

        # --------------------------------------------
        # 3. Write to Fabric Warehouse
        # --------------------------------------------

        writer = (
            df.write
            .mode(WRITE_MODE)
        )

        for option_name, option_value in WAREHOUSE_OPTIONS.items():
            writer = writer.option(
                option_name,
                option_value
            )

        writer.synapsesql(target_table)

        # --------------------------------------------
        # 4. Record success
        # --------------------------------------------

        end_time = datetime.now()

        duration = (
            end_time - start_time
        ).total_seconds()

        execution_results.append({
            "table_name": table_name,
            "status": "SUCCESS",
            "columns": columns_count,
            "duration_seconds": duration,
            "error": None
        })

        print(
            f"SUCCESS: {table_name} copied "
            f"in {duration:.2f} seconds"
        )

    except Exception as e:

        end_time = datetime.now()

        duration = (
            end_time - start_time
        ).total_seconds()

        execution_results.append({
            "table_name": table_name,
            "status": "FAILED",
            "columns": None,
            "duration_seconds": duration,
            "error": str(e)[:2000]
        })

        print(
            f"FAILED: {table_name}"
        )

        print(str(e))

        # Continue with the next table
        continue


print("=" * 80)
print("COPY PROCESS FINISHED")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# EXECUTION SUMMARY
# ============================================================

results_df = spark.createDataFrame(
    execution_results
)

display(
    results_df.orderBy("table_name")
)

total_tables = len(execution_results)

successful_tables = sum(
    1 for x in execution_results
    if x["status"] == "SUCCESS"
)

failed_tables = sum(
    1 for x in execution_results
    if x["status"] == "FAILED"
)

print("=" * 60)
print("LAKEHOUSE TO WAREHOUSE SUMMARY")
print("=" * 60)

print(f"Total tables:      {total_tables}")
print(f"Successful tables: {successful_tables}")
print(f"Failed tables:     {failed_tables}")

if failed_tables > 0:
    print("WARNING: Some tables failed to copy.")
else:
    print("All tables copied successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
