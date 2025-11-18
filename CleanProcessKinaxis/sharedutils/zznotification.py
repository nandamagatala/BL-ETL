# ------------------------------------------------------
# Install dependencies (Databricks-style)
# ------------------------------------------------------
# %pip install azure-identity azure-keyvault-secrets
# %pip install msal

# ------------------------------------------------------
# Imports
# ------------------------------------------------------
import os
import sys
import subprocess
import json
from datetime import datetime, timezone
from azure.identity import DefaultAzureCredential
from azure.keyvault.secrets import SecretClient
import pandas as pd
import json

# ------------------------------------------------------
# CLASS: SecretManager
# ------------------------------------------------------
class SecretManager:
    """
    Handles secret retrieval from Databricks, environment variables, or Azure Key Vault.
    """

    @staticmethod
    def get_secret(scope: str, key: str) -> str:
        """
        Retrieve a secret from Databricks dbutils, environment variable, or Azure Key Vault.
        """
        try:
            if 'dbutils' in globals():
                return globals()['dbutils'].secrets.get(scope=scope, key=key)
            elif hasattr(sys.modules.get('__main__'), 'dbutils'):
                return sys.modules['__main__'].dbutils.secrets.get(scope=scope, key=key)
        except Exception:
            pass

        # Fallback to environment variable
        env_val = os.environ.get(f"{scope.upper()}__{key.upper()}")
        if env_val:
            return env_val

        # Fallback to Azure Key Vault
        try:
            vault_name = os.environ.get("KEY_VAULT_NAME", scope)
            kv_uri = f"https://{vault_name}.vault.azure.net"
            credential = DefaultAzureCredential()
            client = SecretClient(vault_url=kv_uri, credential=credential)
            secret = client.get_secret(key)
            return secret.value
        except Exception as e:
            raise RuntimeError(f"Unable to retrieve secret for scope={scope}, key={key}: {e}")

    @staticmethod
    def install_private_repo(scope: str = "kvBelivDataProd"):
        """
        Installs a private Git repository using secrets from Key Vault or Databricks secrets.
        """
        print("[INFO] Retrieving library install secrets...")

        token = SecretManager.get_secret(scope, "LIBRARY-TOOLS-TOKEN")
        repo = SecretManager.get_secret(scope, "LIBRARY-TOOLS-REPO")
        branch = SecretManager.get_secret(scope, "LIBRARY-TOOLS-BRANCH")

        print(f"[INFO] Installing private repo from Azure DevOps branch '{branch}'...")

        install_cmd = [
            sys.executable,
            "-m",
            "pip",
            "install",
            f"git+https://{token}@dev.azure.com/{repo}@{branch}"
        ]
        subprocess.run(install_cmd, check=True)
        print("[INFO] Private library installed successfully.")


# ------------------------------------------------------
# CLASS: Settings
# ------------------------------------------------------
class Settings:
    """
    Loads and stores configuration values for the Databricks job.
    """

    def __init__(self):
        try:
            if 'dbutils' in globals():
                self.env_mode = globals()['dbutils'].widgets.get('ENV_MODE')
            else:
                self.env_mode = os.environ.get("ENV_MODE", "kvBelivDataProd")
        except Exception:
            self.env_mode = "kvBelivDataProd"

        self.kinaxis_env_mode = "kvBelivDataProd" if os.environ.get('KINAXIS_ENV') == "PRD" else "kvBelivDataDev"
        self.DLBELIVDATA_NAME = SecretManager.get_secret(self.env_mode, 'DLBELIVDATA-NAME')
        self.DLBELIVDATA_KEY_CONNECTION = SecretManager.get_secret(self.env_mode, 'DLBELIVDATA-KEY-CONNECTION')
        self.DLBELIVDATA_CONNECTION = SecretManager.get_secret(self.env_mode, 'DLBELIVDATA-CONNECTION')

        # CONTAINER
        self.CRUDOS_CONTAINER_NAME     = os.environ.get('CRUDOS_CONTAINER_NAME')
        self.PROCESADOS_CONTAINER_NAME = os.environ.get('PROCESADOS_CONTAINER_NAME')
        # LOG
        self.LOG_CONTAINER = os.environ.get('LOG_CONTAINER')
        self.LOG_FILE      = os.environ.get('LOG_FILE')
        self.SYNEXYS_CONTAINER_NAME = "synexys"
        
        if self.kinaxis_env_mode == "kvBelivDataProd":
            self.STORAGE_ACCOUNT = os.environ.get('PROD_STORAGE_ACCOUNT')
            self.SFTP_SERVER = os.environ.get('PROD_KINAXIS_SFTP_SERVER')
            self.SFTP_PORT = os.environ.get('PROD_KINAXIS_SFTP_PORT')
        else:
            self.STORAGE_ACCOUNT = os.environ.get('DEV_STORAGE_ACCOUNT')
            self.SFTP_SERVER = os.environ.get('DEV_KINAXIS_SFTP_SERVER')
            self.SFTP_PORT = os.environ.get('DEV_KINAXIS_SFTP_PORT')


# ------------------------------------------------------
# CLASS: WorkflowHandler
# ------------------------------------------------------
class WorkflowHandler:
    """
    Handles workflow execution, including notifications and error handling.
    """

    def __init__(self, logger, globallog, batch_execution_id, settings=None):
        self.logger = logger
        self.globallog = globallog
        self.batch_execution_id = batch_execution_id
        self.settings = settings or Settings()


    def send_notification(self, job_name: str, error_type: str, event_code: str,
                           table_name: str, error_message: str, record_payload: dict, df_payload=None):
        """
        Sends notifications using SendAutomatedEmail based on job name and error type.
        Config is fetched dynamically from beliv_prd.synexis.notification_config.
        """

        print(f"step 10:inside notification ")

        # 1️⃣ Ensure all required base libraries are installed
        # subprocess.run(
        #     [sys.executable, "-m", "pip", "install", "msal", "pandas", "openpyxl",
        #      "requests", "Office365-REST-Python-Client", "azure-identity", "azure-keyvault-secrets"],
        #     check=True
        # )

        # 2️⃣ Install private repo dynamically
        # SecretManager.install_private_repo(Settings.env_mode)

        3️⃣ Import after installation
        from pyspark.sql import SparkSession
        sys.path.append("/Workspace/Repos/kinaxis_consultor1@be-liv-externos.com/DBCleanProcessBelivDataDev/CleanProcessKinaxis/sharedutils")
        from sendautomatedemail import SendAutomatedEmail

        try:

            print(f"step 20:{table_name}, {event_code}, {error_type}, {self.settings.env_mode} ")

            self.globallog.info(f"[NOTIFY] Preparing notification for job={job_name}, type={error_type}", ignore=False)

            send_email = SendAutomatedEmail(
                SecretManager.get_secret(self.settings.env_mode, 'TENANT-ID-APPLICATION-KV'),
                SecretManager.get_secret(self.settings.env_mode, 'CLIENT-ID-APPLICATION-KV'),
                SecretManager.get_secret(self.settings.env_mode, 'CLIENT-SECRET-APPLICATION-KV'),
                table_name,
                SendAutomatedEmail.Event.WARNING.value if error_type.lower() == "warning"
                else SendAutomatedEmail.Event.FAILURE.value
            )

            df = pd.DataFrame(json.loads(record_payload))
            
 
            # Convert the DataFrame to HTML for the email body
            body = f"""
                <h2>{error_type.upper()} Notification</h2>
                <p><b>Workflow Name:</b> wf_{table_name}</p>
                <p><b>Table:</b> {table_name}</p>
                <p><b>Event Code:</b> {event_code}</p>
                <p><b>Message:</b> {error_message}</p>
                <p><b>Timestamp:</b> {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}</p>
                <p><b>Invalid Records:</b></p>
                {df.to_html(index=False)}
            """

            section_type = (
                SendAutomatedEmail.Section.WARNINGS.value
                if error_type.lower() == "warning"
                else SendAutomatedEmail.Section.ERRORS.value
            )

            send_email.addHTML(section_type, body)
            send_email.sendEmail()

            self.globallog.info(f"[NOTIFY] Notification email sent for {job_name}", ignore=False)

        except Exception as e:
            self.globallog.info(f"[NOTIFY] Failed to send notification: {str(e)}", ignore=False)




# ------------------------------------------------------
# MAIN EXECUTION
# ------------------------------------------------------
# def main():
    # 1️⃣ Initialize settings
    # settings = Settings()

    # # 2️⃣ Install the private repo and import GlobalLog
    # # SecretManager.install_private_repo(settings.env_mode)
    # from librarytools import GlobalLog

    # # 3️⃣ Initialize global log object
    # GLOBALLOG = GlobalLog(
    #     filename="gold_HDA",
    #     fuente="gold_HDA",
    #     dl_connection=settings.DLBELIVDATA_CONNECTION,
    #     log_container=settings.LOG_CONTAINER,
    #     log_file=settings.LOG_FILE,
    #     zona="zona-procesados",
    #     origen="zona-crudos"
    # )

#     # 4️⃣ Create workflow handler
#     workflow_handler = WorkflowHandler(
#         logger=None,
#         globallog=GLOBALLOG,
#         batch_execution_id=None,
#         settings=settings
#     )

#     # 5️⃣ Example call
#     workflow_handler.send_notification(
#         job_name="wf_"+"gold_customer_master",
#         error_type="failure",
#         event_code="ERR_REFERENCE",
#         table_name="gold_customer_master",
#         error_message="Reference mismatch (filter=no): 92/92 rows in gold_customer_master have no matching records in beliv_prd.synexis.gold_site_master for mapping [('sitevalue_name', 'value')].",
#         record_payload='[{"name": "BA022799", "sitevalue_name": "KASIM_66377"}, {"name": "BA017890", "sitevalue_name": "THE_TESALIA_30001"}, {"name": "BA010942", "sitevalue_name": "RECINOS_66624"}, {"name": "BA019174", "sitevalue_name": "CORRIPIO_66274"}, {"name": "AA577601", "sitevalue_name": "PENTRADE DUTY FREE B V_68472"}, {"name": "BA013074", "sitevalue_name": "EMBOTELLADORA_LA_REYNA_66332"}, {"name": "AA577392", "sitevalue_name": "UNIDEX_68195"}]'
#     )


# # Run main when executed directly
# if __name__ == "__main__":
#     main()
