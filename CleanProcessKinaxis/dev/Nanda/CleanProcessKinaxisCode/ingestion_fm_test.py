import os
from datetime import datetime
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, TimestampType


# ============================================================
# 1. Environment & Secret Retrieval
# ============================================================

def get_environment_config():
    env = os.environ.get("ENV", "dev")

    if env.lower() == "prd":
        storage_env_mode = "kvBelivDataProd"
    elif env.lower() == "qa":
        storage_env_mode = "kvBelivDataProd"
    else:
        storage_env_mode = "kvBelivDataDev"

    print(f"Environment: {env}")
    print(f"Storage Key Vault Scope: {storage_env_mode}")
    print("=" * 80)

    return env, storage_env_mode


def get_storage_secrets(storage_env_mode):
    try:
        storage_name = dbutils.secrets.get(
            scope=storage_env_mode,
            key="DLBELIVDATA-NAME"
        )

        storage_key = dbutils.secrets.get(
            scope=storage_env_mode,
            key="DLBELIVDATA-KEY-CONNECTION"
        )

        print("✅ Successfully retrieved secrets")
        return storage_name, storage_key

    except Exception as e:
        raise Exception(f"Secret retrieval failed: {str(e)}")


# ============================================================
# 2. Spark Configuration
# ============================================================

def configure_spark(storage_name, storage_key):
    spark.conf.set(
        f"fs.azure.account.auth.type.{storage_name}.dfs.core.windows.net",
        "SharedKey"
    )

    spark.conf.set(
        f"fs.azure.account.key.{storage_name}.dfs.core.windows.net",
        storage_key
    )

    print("✅ Spark configured with SharedKey authentication")


# ============================================================
# 3. Container Access Test
# ============================================================

def test_container_access(storage_name, containers):
    print("Testing container access...")
    print("=" * 80)

    for container in containers:
        try:
            path = f"abfss://{container}@{storage_name}.dfs.core.windows.net/"
            files = dbutils.fs.ls(path)

            print(f"✅ Container '{container}' accessible")
            print(f"Items found: {len(files)}")

        except Exception as e:
            print(f"❌ Container '{container}' failed: {str(e)}")


# ============================================================
# 4. Write / Read Test
# ============================================================

def test_write_read(storage_name, container_name):
    print("Testing write/read operation...")
    print("=" * 80)

    test_path = f"abfss://{container_name}@{storage_name}.dfs.core.windows.net/connection_test/"

    try:
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("test_value", StringType(), True),
            StructField("timestamp", TimestampType(), True)
        ])

        data = [
            (1, "connection_test", datetime.now()),
            (2, "write_test", datetime.now()),
            (3, "read_test", datetime.now())
        ]

        df = spark.createDataFrame(data, schema)

        df.write.mode("overwrite").format("delta").save(test_path)

        read_df = spark.read.format("delta").load(test_path)

        print("✅ Write successful")
        print("✅ Read successful")
        print(f"Rows: {read_df.count()}")

        read_df.show()

        dbutils.fs.rm(test_path, recurse=True)
        print("✅ Cleanup successful")

    except Exception as e:
        print(f"❌ Write/Read test failed: {str(e)}")


# ============================================================
# 5. Source Path Validation
# ============================================================

def test_source_paths(storage_name, container_name):
    source_paths = [
        "sap/orders/",
        "crm/contacts/",
        "erp/invoices/",
        "warehouse/inventory/",
        "logistics/shipments/"
    ]

    print("Testing source paths...")
    print("=" * 80)

    for path in source_paths:
        full_path = f"abfss://{container_name}@{storage_name}.dfs.core.windows.net/{path}"

        try:
            items = dbutils.fs.ls(full_path)
            print(f"✅ Path exists: {path} | Items: {len(items)}")

        except Exception:
            print(f"⚠️ Path does not exist: {path}")


# ============================================================
# 6. Quick Connection Test
# ============================================================

def quick_connection_test(env="dev"):
    try:
        if env.lower() == "prd":
            scope = "kvBelivDataProd"
        elif env.lower() == "qa":
            scope = "kvBelivDataProd"
        else:
            scope = "kvBelivDataDev"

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

        test_path = f"abfss://synexys@{storage_name}.dfs.core.windows.net/"
        dbutils.fs.ls(test_path)

        print(f"✅ Connection successful for environment: {env}")
        return True

    except Exception as e:
        print(f"❌ Connection failed: {str(e)}")
        return False


# ============================================================
# MAIN EXECUTION
# ============================================================

def main():
    env, storage_scope = get_environment_config()
    storage_name, storage_key = get_storage_secrets(storage_scope)

    configure_spark(storage_name, storage_key)

    # raw_container = os.environ.get("CRUDOS_CONTAINER_NAME", "zona-crudos")
    framework_container = "synexys"

    test_container_access(
        storage_name,
        [ framework_container]
    )

    test_write_read(storage_name, framework_container)
    # test_source_paths(storage_name, raw_container)

    print("=" * 80)
    print("CONNECTION TEST COMPLETED")
    print("=" * 80)


if __name__ == "__main__":
    main()