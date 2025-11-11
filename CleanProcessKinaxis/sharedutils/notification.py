import os
import sys
import subprocess
from datetime import datetime
from azure.identity import DefaultAzureCredential
from azure.keyvault.secrets import SecretClient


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
    # 1️⃣ Install all base libraries
    subprocess.run(
        [sys.executable, "-m", "pip", "install", "msal", "pandas", "openpyxl",
         "requests", "Office365-REST-Python-Client", "azure-identity", "azure-keyvault-secrets"],
        check=True
    )

    # 2️⃣ Install your private repo dynamically
    install_private_repo()

    # 3️⃣ Import after installation
    from sendautomatedemail import SendAutomatedEmail
    from sendemail import SendEmail
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("NotificationJob").getOrCreate()

    # 4️⃣ Initialize settings
    settings = Settings()

    # 5️⃣ Run your Spark SQL logic
    # df_clientes = spark.sql("SELECT * FROM beliv_prd.synexis.gold_site_master").toPandas()

    # 6️⃣ Send email if there are records
    # if len(df_clientes) > 0:
    #     send_email = SendEmail(
    #         get_secret(settings.env_mode, 'TENANT-ID-APPLICATION-KV'),
    #         get_secret(settings.env_mode, 'CLIENT-ID-APPLICATION-KV'),
    #         get_secret(settings.env_mode, 'CLIENT-SECRET-APPLICATION-KV'),
    #          "kinaxis_consultor1@be-liv-externos.com",
    #         "CustomerSynexisMissing",
    #         "SendAutomatedEmail.Event.WARNING.value"
    #     )

    #     body = '<h1> Clientes para synexis con error: </h1>'
    #     body += df_clientes.to_html(index=False)
    #     send_email.addHTML("SendAutomatedEmail.Section.WARNINGS.value", body)
    #     send_email.sendEmail()

    #     print("[INFO] Notification email sent successfully.")
    # else:
    #     print("[INFO] No hay nuevos registros")

    print("[INFO] sending email")

    sendemail = SendEmail(
    get_secret(settings.env_mode, 'TENANT-ID-APPLICATION-KV')
    ,get_secret(settings.env_mode, 'CLIENT-ID-APPLICATION-KV')
    ,get_secret(settings.env_mode, 'CLIENT-SECRET-APPLICATION-KV')
    ,"kinaxis_consultor1@be-liv-externos.com" #only Recipients emails
    # ,"nanda.magatala@bristlecone.com" #only Recipients emails
    ,"Test from notebook"
    ,"<h1>Test2 </h1>")
    sendemail.auth()
    sendemail.sendEmail()


# ---------------------------------------
# ENTRY POINT
# ---------------------------------------
if __name__ == "__main__":
    main()

