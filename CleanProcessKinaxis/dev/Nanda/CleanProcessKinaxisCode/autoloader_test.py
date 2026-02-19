import os
from datetime import datetime

from pyspark.sql.functions import (
    lit,
    current_timestamp,
    input_file_name,
    sha2,
    concat_ws,
    col,
    split,
    element_at
)

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType
)


# ============================================================
# 1. Environment & Storage Configuration
# ============================================================

def get_environment():
    env = os.environ.get("ENV", "dev")

    if env.lower() == "prd":
        scope = "kvBelivDataProd"
    elif env.lower() == "qa":
        scope = "kvBelivDataProd"
    else:
        scope = "kvBelivDataDev"

    print(f"Environment: {env}")
    print(f"Key Vault Scope: {scope}")
    print("=" * 80)

    return env, scope


def configure_storage(scope):
    storage_name = dbutils.secrets.get(scope=scope, key="DLBELIVDATA-NAME")
    storage_key = dbutils.secrets.get(scope=scope, key="DLBELIVDATA-KEY-CONNECTION")

    spark.conf.set(
        f"fs.azure.account.auth.type.{storage_name}.dfs.core.windows.net",
        "SharedKey"
    )

    spark.conf.set(
        f"fs.azure.account.key.{storage_name}.dfs.core.windows.net",
        storage_key
    )

    print(f"✅ Storage configured: {storage_name}")

    return storage_name


# ============================================================
# 2. Configuration Builder
# ============================================================

def build_config(storage_name):

    source_name = "test_orders"
    source_container = "synexys"
    source_path = "test/orders/"

    target_catalog = "beliv_dev"
    target_schema = "synexis"
    target_table = f"{target_catalog}.{target_schema}.test_orders_bronze"

    framework_container = "synexys"

    checkpoint_path = (
        f"abfss://{framework_container}@{storage_name}.dfs.core.windows.net/"
        f"ingestion_framework/checkpoints/{source_name}/"
    )

    bad_records_path = (
        f"abfss://{framework_container}@{storage_name}.dfs.core.windows.net/"
        f"ingestion_framework/bad_records/{source_name}/"
    )

    full_source_path = (
        f"abfss://{source_container}@{storage_name}.dfs.core.windows.net/"
        f"{source_path}"
    )

    batch_id = f"b-{datetime.now().strftime('%Y%m%d-%H%M%S')}"

    config = {
        "source_name": source_name,
        "full_source_path": full_source_path,
        "target_table": target_table,
        "checkpoint_path": checkpoint_path,
        "bad_records_path": bad_records_path,
        "batch_id": batch_id,
        "key_columns": ["order_id"]
    }

    print("Configuration:")
    for k, v in config.items():
        print(f"  {k}: {v}")

    print("=" * 80)

    return config


# ============================================================
# 3. Expected Schema
# ============================================================

def get_expected_schema():
    schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("order_date", StringType(), False),
        StructField("product_name", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("status", StringType(), True),
        StructField("region", StringType(), True)
    ])

    print("Expected Schema:")
    print(schema.simpleString())
    print("=" * 80)

    return schema


# ============================================================
# 4. AutoLoader Stream Creation
# ============================================================

def create_autoloader_stream(config, schema):

    print("Creating AutoLoader stream...")

    df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", config["checkpoint_path"])
        .option("cloudFiles.useNotifications", "false")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("header", "true")
        .option("delimiter", ",")
        .schema(schema)
        .load(config["full_source_path"])
    )

    print("✅ Stream created successfully")
    return df


# ============================================================
# 5. Metadata Enrichment
# ============================================================

def enrich_with_metadata(df, config):

    enriched_df = (
        df
        .withColumn("batch_id", lit(config["batch_id"]))
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn(
            "source_file_name",
            element_at(
                split(col("_metadata.file_path"), "/"),
                -1
            )
        )
        .withColumn(
            "record_hash",
            sha2(
                concat_ws(
                    "||",
                    *[col(k) for k in config["key_columns"]]
                ),
                256
            )
        )
    )

    print("✅ Metadata columns added (Unity Catalog compatible)")
    return enriched_df


# ============================================================
# 6. Streaming Write
# ============================================================

def run_stream_write(df, config):

    print(f"Writing to table: {config['target_table']}")
    print("=" * 80)

    query = (
        df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", config["checkpoint_path"])
        .option("badRecordsPath", config["bad_records_path"])
        .option("mergeSchema", "false")
        .trigger(availableNow=True)
        .toTable(config["target_table"])
    )

    query.awaitTermination()

    print("✅ Streaming write completed")

    return query


# ============================================================
# 7. Metrics Extraction
# ============================================================

def extract_metrics(query, config):

    progress = query.lastProgress

    if not progress:
        print("⚠️ No progress info (no new files)")
        return

    records_read = progress.get("numInputRows", 0)
    records_written = progress.get("sink", {}).get("numOutputRows", 0)

    print("=" * 80)
    print("INGESTION SUMMARY")
    print("=" * 80)
    print(f"Batch ID: {config['batch_id']}")
    print(f"Records Read: {records_read:,}")
    print(f"Records Written: {records_written:,}")
    print("=" * 80)


# ============================================================
# 8. Verification
# ============================================================

def verify_table(config):

    print(f"Verifying table: {config['target_table']}")
    print("=" * 80)

    df = spark.table(config["target_table"])

    total_rows = df.count()
    print(f"Total rows: {total_rows:,}")

    df.orderBy(col("ingestion_timestamp").desc()).show(5, truncate=False)

    df.groupBy("batch_id") \
        .count() \
        .orderBy(col("batch_id").desc()) \
        .show(5)

    print("=" * 80)


# ============================================================
# MAIN
# ============================================================

def main():

    env, scope = get_environment()
    storage_name = configure_storage(scope)

    config = build_config(storage_name)
    schema = get_expected_schema()

    stream_df = create_autoloader_stream(config, schema)
    enriched_df = enrich_with_metadata(stream_df, config)

    query = run_stream_write(enriched_df, config)

    extract_metrics(query, config)
    verify_table(config)

    print("AUTOLOADER TEST COMPLETED")


if __name__ == "__main__":
    main()