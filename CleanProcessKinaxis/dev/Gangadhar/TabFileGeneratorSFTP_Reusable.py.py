# Databricks notebook source
# MAGIC %pip install paramiko 

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import expr
from typing import List, Dict
import uuid
import os
from azure.storage.blob import BlobServiceClient
import paramiko
import os
import time
from io import StringIO, BytesIO
from datetime import datetime, timedelta


import sys
sys.path.append("/Workspace/Repos/kinaxis_consultor1@be-liv-externos.com/DBCleanProcessBelivDataDev/CleanProcessKinaxis/shared-utils")

from Execution_Logger import ExecutionLogger


from pyspark.sql import SparkSession
from pyspark.sql.functions import expr
from typing import List, Dict
import uuid
import os
from azure.storage.blob import BlobServiceClient


# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import expr
from typing import List, Dict
import uuid
import os
from azure.storage.blob import BlobServiceClient
import paramiko
import os
import time
from io import StringIO, BytesIO
from datetime import datetime, timedelta


import sys
sys.path.append("/Workspace/Repos/kinaxis_consultor1@be-liv-externos.com/DBCleanProcessBelivDataDev/CleanProcessKinaxis/shared-utils")

from Execution_Logger import ExecutionLogger


from pyspark.sql import SparkSession
from pyspark.sql.functions import expr
from typing import List, Dict
import uuid
import os
from azure.storage.blob import BlobServiceClient

class SFTPUploader:
    def __init__(
        self,
        spark,
        globallog,
        sftp_host: str,
        sftp_port: int,
        sftp_username: str,
        sftp_password: str,
        remote_base_dir_prefix: str 
    ):
        self.spark = spark
        self.globallog = globallog
        self.sftp_host = sftp_host
        self.sftp_port = sftp_port
        self.sftp_username = sftp_username
        self.sftp_password = sftp_password
        self.remote_base_dir_prefix = remote_base_dir_prefix
        self.remote_dir = self._generate_remote_path()
        self.timestamp_human = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")
        self.transport = None
        self.sftp = None

   
    def generate_and_upload_tab_file(
        self,
        spark: SparkSession,
        table_name: str,
        selected_columns: List[str],
        transformations: Dict[str, str],
        output_path: str,
        output_filename: str,
        storage_account: str,
        SYNEXYS_CONTAINER_NAME: str,
        blob_service_client: BlobServiceClient,
        filter_condition: str='1=1'
        ) -> None:
        """
        Reads a Spark table, applies transformations, writes tab-delimited file to ADLS,
        uploads it to the final path, and deletes temporary directory.
        """
       
        self.globallog.info(f'{self.globallog.filename} generate and upload tab started', ignore=False)
        try:
            # Step 1: Load table
            df = spark.table(table_name).filter(filter_condition)
            
            if df.count() == 0:
                self.globallog.info(f'{self.globallog.filename} generate and upload tab rows count : {df.count()}', ignore=False)
                return df.count()
            # Step 2: Apply transformations
            if transformations:
                for col_name, expr_str in transformations.items():
                    df = df.withColumn(col_name, expr(expr_str))

            # Step 3: Select specified columns
            export_df = df.select(*selected_columns)
            self.globallog.info(f'{self.globallog.filename} generate and upload tab : data selected', ignore=False)
            # Step 4: Prepare unique temp directory in ADLS (via abfss)
            temp_dir_uuid = f"tmp_upload_{uuid.uuid4()}"
            temp_abfss_path = f"abfss://{SYNEXYS_CONTAINER_NAME}@{storage_account}.dfs.core.windows.net/{temp_dir_uuid}"
            blob_prefix = f"{temp_dir_uuid}/"
            output_file_path = output_path  + output_filename

            # Step 5: Write tab-delimited file as a single partition
            self.globallog.info(f'{self.globallog.filename} # Step 5: Write tab-delimited file as a single partition', ignore=False)
            export_df.coalesce(1).write.mode("overwrite") \
                .option("sep", "\t") \
                .option("header", "true") \
                .csv(temp_abfss_path)

            # Step 6: Use Blob SDK to find and upload the part file
            self.globallog.info(f'{self.globallog.filename} # Step 6: Use Blob SDK to find and upload the part file', ignore=False)
            container_client = blob_service_client.get_container_client(SYNEXYS_CONTAINER_NAME)
            blob_list = list(container_client.list_blobs(name_starts_with=blob_prefix))

            uploaded = False
            for blob in blob_list:
                if blob.name.endswith(".csv"):
                    # Download and re-upload to final path
                    blob_data = container_client.get_blob_client(blob).download_blob().readall()
                    container_client.get_blob_client(blob=output_file_path).upload_blob(blob_data, overwrite=True)
                    print(f"Tab file uploaded successfully to: {output_file_path}")
                    uploaded = True
                    break

            if not uploaded:
                self.globallog.error("No .csv output file found in temp directory", ignore=False)
                raise FileNotFoundError("No .csv output file found in temp directory")

            # Step 7: Clean up temp directory
            for blob in blob_list:
                container_client.delete_blob(blob.name)
            print(f"Temporary directory {blob_prefix} cleaned up.")
            self.globallog.info(f'{self.globallog.filename} # Temporary directory {blob_prefix} cleaned up.', ignore=False)

            for blob in container_client.list_blobs(name_starts_with=blob_prefix):
                container_client.delete_blob(blob.name)
                print(blob.name, blob.size)
                
            try:
                container_client.delete_blob(f"{blob_prefix}")
            except Exception as e :
                pass  # It's okay if it doesn't exist
             #return df.count()
        except Exception as e:
            print(f"Error occurred during tab file generation and upload: {str(e)}")
            self.globallog.error(f'{self.globallog.filename} Error in generate and upload tab file : {str(e)}', ignore=False)
            ExecutionLogger.log_data_event(self,
                    event_code="ERR_1004",
                    task_execution_id="N/A",
                    table_name="N/A",
                    column_name=selected_columns,
                    record_payload={},
                    event_time=datetime.utcnow(),
                    error_message=str(e)
                )
            raise

    
    def _generate_remote_path(self) -> str:
        """
        Generate a daily directory path like BLVD02_DEV01/Extract/Beliv/20250715.121212.
        If a folder for today's date already exists, reuse it.
        """
        date_str = datetime.utcnow().strftime("%Y%m%d")
        existing = self._find_existing_folder_with_today_date(date_str)
        if existing:
            return existing
        time_str = datetime.utcnow().strftime("%H%M%S")
        return f"{self.remote_base_dir_prefix}-{date_str}.{time_str}"
    
    def _find_existing_folder_with_today_date(self, date_str: str) -> str:
        """
        Scan SFTP for folders that match today's date format (e.g., Beliv.20250715*)
        and return the first matching folder if it exists.
        """
        base_path = "/".join(self.remote_base_dir_prefix.split("/")[:-1])
        parent_folder = base_path if base_path else "."
        try:
            folders = self.sftp.listdir(parent_folder)
            pattern = re.compile(f"{self.remote_base_dir_prefix.split('/')[-1]}-{date_str}.*")
            for folder in folders:
                if pattern.match(folder):
                    return f"{base_path}/{folder}" if base_path else folder
        except IOError:
            pass
        return None


    # def _generate_remote_path(self) -> str:
    #     """Generate a daily directory path like BLVD02_DEV01/Extract/Beliv/20250611"""
    #     date_str = datetime.utcnow().strftime("%Y%m%d")
    #     return f"{self.remote_base_dir_prefix}-{date_str}"

    # def _list_tab_files(self) -> list:
    #     try:
    #         files = dbutils.fs.ls(self.file_input_dir)
    #         return [f.path for f in files if f.path.endswith(".tab")]
    #     except Exception as e:
    #         raise RuntimeError(f"Error listing files in {self.file_input_dir}: {e}")

    def _connect(self):
        self.transport = paramiko.Transport((self.sftp_host, self.sftp_port))
        self.transport.connect(username=self.sftp_username, password=self.sftp_password)
        self.sftp = paramiko.SFTPClient.from_transport(self.transport)
        print(f"[INFO] Connected to SFTP server: {self.sftp_host}")

    def _disconnect(self):
        if self.sftp: self.sftp.close()
        if self.transport: self.transport.close()
        print("[INFO] SFTP connection closed.")

    def _ensure_remote_path(self, remote_path: str):
        parts = remote_path.strip("/").split("/")
        current_path = ""
        for part in parts:
            current_path = f"{current_path}/{part}" if current_path else part
            try:
                self.sftp.listdir(current_path)
            except IOError:
                self.sftp.mkdir(current_path)
                print(f"[INFO] Created directory: {current_path}")

    def _convert_df_to_tsv(self, df) -> str:
        return "\n".join(
            ["\t".join(df.columns)] +
            ["\t".join([str(cell) for cell in row]) for row in df.collect()]
        )

    def _remote_path_exists(self, path: str) -> bool:
        try:
            self.sftp.listdir(path)
            return True
        except IOError:
            return False

    
    def upload_single_file(self, source_file_path: str, file_name: str):
        """
        Uploads a single file to SFTP from a specified ADLS or blob file path.

        :param source_file_path: Full Azure path (abfss://...) to the file
        :param file_name: Name of the file on the SFTP server
        """
        self.globallog.info(f'Uploading single file: {source_file_path} as {file_name}', ignore=False)
        try:
            self._connect()

            # Reuse the date-based directory for today
            if not self._remote_path_exists(self.remote_dir):
                self._ensure_remote_path(self.remote_dir)
            else:
                self.globallog.info(f'Directory already exists on SFTP: {self.remote_dir}', ignore=False)

            # Read file from ADLS into DataFrame
            df = self.spark.read.option("header", True).option("delimiter", "\t").csv(source_file_path)
            self.globallog.info(f'Read file from: {source_file_path} with {df.count()} records', ignore=False)

            # Convert to TSV
            tsv_content = self._convert_df_to_tsv(df)

            # Upload to SFTP
            remote_path = f"{self.remote_dir}/{file_name}"
            with BytesIO(tsv_content.encode("utf-8")) as f_obj:
                self.sftp.putfo(f_obj, remote_path)
            self.globallog.info(f'Uploaded {file_name} → {remote_path}', ignore=False)

            # Upload extract.done file
            time.sleep(2)
            extract_done_path = f"{self.remote_dir}/extract.done"
            with StringIO("") as done_obj:
                self.sftp.putfo(done_obj, extract_done_path)
            self.globallog.info(f'Uploaded extract.done → {extract_done_path}', ignore=False)

        except Exception as e:
            
            ExecutionLogger.log_data_event(self,
                 event_code="ERR_1005",
                 task_execution_id="N/A",
                 table_name="N/A",
                 column_name="N/A",
                 record_payload={},
                 event_time=datetime.utcnow(),
                 error_message=str(e)
             )
            self.globallog.error(f'SFTP single-file upload failed: {str(e)}', ignore=False)
            raise
        finally:
            self._disconnect()
