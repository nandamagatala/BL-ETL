%pip install azure-identity azure-keyvault-secrets
%pip install msal
%pip install azure-identity azure-keyvault-secrets

import os
import sys
import subprocess
from datetime import datetime
from azure.identity import DefaultAzureCredential
from azure.keyvault.secrets import SecretClient
import json
from datetime import datetime, timezone     

def get_secret(scope: str, key: str) -> str:
    """
    Retrieve secret from Databricks dbutils, environment variable, or Azure Key Vault.
    Works for both Databricks .py jobs and local runs.
    """
    try:
        if 'dbutils' in globals():
            return globals()['dbutils'].secrets.get(scope=scope, key=key)
        elif hasattr(sys.modules.get('__main__'), 'dbutils'):
            return sys.modules['__main__'].dbutils.secrets.get(scope=scope, key=key)
    except Exception:
        pass

    env_val = os.environ.get(f"{scope.upper()}__{key.upper()}")
    if env_val:
        return env_val

    try:
        vault_name = os.environ.get("KEY_VAULT_NAME", scope)
        kv_uri = f"https://{vault_name}.vault.azure.net"
        credential = DefaultAzureCredential()
        client = SecretClient(vault_url=kv_uri, credential=credential)
        secret = client.get_secret(key)
        return secret.value
    except Exception as e:
        raise RuntimeError(f"Unable to retrieve secret for scope={scope}, key={key}: {e}")


def install_private_repo(scope: str = "kvBelivDataProd"):
    """
    Installs a private Git repository using secrets from Key Vault or Databricks secrets.
    """
    print("[INFO] Retrieving library install secrets...")

    token = get_secret(scope, "LIBRARY-TOOLS-TOKEN")
    repo = get_secret(scope, "LIBRARY-TOOLS-REPO")
    branch = get_secret(scope, "LIBRARY-TOOLS-BRANCH")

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

class WorkflowHandler:
    def __init__(self, logger, globallog, batch_execution_id, settings):
        self.logger = logger
        self.globallog = globallog
        self.batch_execution_id = batch_execution_id
        self.settings = settings

    def _send_notification(self, job_name: str, error_type: str, event_code: str,
                            table_name: str, error_message: str, record_payload: dict, df_payload=None):
            """
            Sends notifications using SendAutomatedEmail based on job name and error type.
            Config is fetched dynamically from beliv_prd.synexis.notification_config.
            """

                # 1️⃣ Install all base libraries
            subprocess.run(
                [sys.executable, "-m", "pip", "install", "msal", "pandas", "openpyxl",
                "requests", "Office365-REST-Python-Client", "azure-identity", "azure-keyvault-secrets"],
                check=True
            )

            # 2️⃣ Install your private repo dynamically
            install_private_repo()

            # 3️⃣ Import after installation
            # from sendautomatedemail import SendAutomatedEmail
            # from sendemail import SendEmail
            from pyspark.sql import SparkSession

            # import sys
            sys.path.append("/Workspace/Repos/kinaxis_consultor1@be-liv-externos.com/DBCleanProcessBelivDataDev/CleanProcessKinaxis/sharedutils")
            from sendautomatedemail import SendAutomatedEmail


            try:
                self.globallog.info(f"[NOTIFY] Preparing notification for job={job_name}, type={error_type}", ignore=False)

                # 2️⃣ Create SendAutomatedEmail object
                send_email = SendAutomatedEmail(
                    dbutils.secrets.get(scope=self.settings.env_mode, key="TENANT-ID-APPLICATION-KV"),
                    dbutils.secrets.get(scope=self.settings.env_mode, key="CLIENT-ID-APPLICATION-KV"),
                    dbutils.secrets.get(scope=self.settings.env_mode, key="CLIENT-SECRET-APPLICATION-KV"),
                    job_name,  # subject or job identifier
                    SendAutomatedEmail.Event.WARNING.value if error_type.lower() == "warning"
                    else SendAutomatedEmail.Event.ERROR.value
                )

                # 3️⃣ Build email body (HTML)
                body = f"""
                    <h2>{error_type.upper()} Notification</h2>
                    <p><b>Job:</b> {job_name}</p>
                    <p><b>Table:</b> {table_name}</p>
                    <p><b>Event Code:</b> {event_code}</p>
                    <p><b>Message:</b> {error_message}</p>
                    <p><b>Timestamp:</b> {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}</p>
                    <p><b>Record Payload:</b></p>
                    <pre>{json.dumps(record_payload, indent=2)}</pre>
                """

                # Optionally append DataFrame preview (if passed)
                if df_payload is not None:
                    try:
                        html_preview = df_payload.toPandas().to_html(index=False)
                        body += f"<h3>Sample Data:</h3>{html_preview}"
                    except Exception:
                        pass

                # 4️⃣ Add email content
                section_type = (
                    SendAutomatedEmail.Section.WARNINGS.value
                    if error_type.lower() == "warning"
                    else SendAutomatedEmail.Section.ERRORS.value
                )

                send_email.addHTML(section_type, body)

                # 5️⃣ Add recipients dynamically
                send_email.addRecipients(recipients)

                # 6️⃣ Send the email
                send_email.sendEmail()
                self.globallog.info(f"[NOTIFY] Notification email sent to {recipients}", ignore=False)

            except Exception as e:
                self.globallog.info(f"[NOTIFY] Failed to send notification: {str(e)}", ignore=False)



# ---------------------------------------
# SETTINGS CLASS (adapted for Python file)
# ---------------------------------------
class Settings:
    def __init__(self):
        try:
            if 'dbutils' in globals():
                self.env_mode = globals()['dbutils'].widgets.get('ENV_MODE')
            else:
                self.env_mode = os.environ.get("ENV_MODE", "kvBelivDataProd")
        except Exception:
            self.env_mode = "kvBelivDataProd"

        self.DLBELIVDATA_NAME = get_secret(self.env_mode, 'DLBELIVDATA-NAME')
        self.DLBELIVDATA_KEY_CONNECTION = get_secret(self.env_mode, 'DLBELIVDATA-KEY-CONNECTION')
        self.DLBELIVDATA_CONNECTION = get_secret(self.env_mode, 'DLBELIVDATA-CONNECTION')

# ---------------------------------------
# MAIN FUNCTION
# ---------------------------------------
def main():


    _send_notification(
        job_name="gold_customer_master",
        error_type="warning",
        event_code="ERR_REFERENCE",
        table_name="gold_customer_master",
        error_message="Reference mismatch (filter=no): 92/92 rows in gold_customer_master have no matching records in beliv_prd.synexis.gold_site_master for mapping [('sitevalue_name', 'value')].",
        record_payload="[{\"sitevalue_name\": \"9999\"}]"
    )



    # # 1️⃣ Install all base libraries
    # subprocess.run(
    #     [sys.executable, "-m", "pip", "install", "msal", "pandas", "openpyxl",
    #      "requests", "Office365-REST-Python-Client", "azure-identity", "azure-keyvault-secrets"],
    #     check=True
    # )

    # # 2️⃣ Install your private repo dynamically
    # install_private_repo()

    # # 3️⃣ Import after installation
    # # from sendautomatedemail import SendAutomatedEmail
    # # from sendemail import SendEmail
    # from pyspark.sql import SparkSession

    # # import sys
    # sys.path.append("/Workspace/Repos/kinaxis_consultor1@be-liv-externos.com/DBCleanProcessBelivDataDev/CleanProcessKinaxis/sharedutils")
    # from sendautomatedemail import SendAutomatedEmail


    # spark = SparkSession.builder.appName("NotificationJob").getOrCreate()

    # # 4️⃣ Initialize settings
    # settings = Settings()

    # # 5️⃣ Run your Spark SQL logic
    # df_clientes = spark.sql("SELECT * FROM beliv_prd.synexis.gold_site_master limit 10").toPandas()

    # # 6️⃣ Send email if there are records
    # if len(df_clientes) > 0:
    #     send_email = SendAutomatedEmail(
    #         get_secret(settings.env_mode, 'TENANT-ID-APPLICATION-KV'),
    #         get_secret(settings.env_mode, 'CLIENT-ID-APPLICATION-KV'),
    #         get_secret(settings.env_mode, 'CLIENT-SECRET-APPLICATION-KV'),
    #         "gold_customer_master",
    #         SendAutomatedEmail.Event.WARNING.value
    #     )

    #     body = '<h1> Clientes para synexis con error: </h1>'
    #     body += df_clientes.to_html(index=False)
    #     send_email.addHTML(SendAutomatedEmail.Section.WARNINGS.value, body)
    #     send_email.sendEmail()

    #     print("[INFO] Notification email sent successfully.")
    # else:
    #     print("[INFO] No hay nuevos registros")

    # print("[INFO] sending email")

    # sendemail = SendEmail(
    # get_secret(settings.env_mode, 'TENANT-ID-APPLICATION-KV')
    # ,get_secret(settings.env_mode, 'CLIENT-ID-APPLICATION-KV')
    # ,get_secret(settings.env_mode, 'CLIENT-SECRET-APPLICATION-KV')
    # ,"kinaxis_consultor1@be-liv-externos.com" #only Recipients emails
    # # ,"nanda.magatala@bristlecone.com" #only Recipients emails
    # ,"Test from notebook"
    # ,"<h1>Test2 </h1>")
    # sendemail.auth()
    # sendemail.sendEmail()


# ---------------------------------------
# ENTRY POINT
# ---------------------------------------
if __name__ == "__main__":
    main()

