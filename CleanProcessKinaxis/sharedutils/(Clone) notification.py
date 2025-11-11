%pip install azure-identity azure-keyvault-secrets

%pip install msal
%pip install pandas
%pip install openpyxl
%pip install requests
%pip install Office365-REST-Python-Client
%pip install azure-identity azure-keyvault-secrets

token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo  = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch= dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

import os
from azure.identity import DefaultAzureCredential
from azure.keyvault.secrets import SecretClient

import os
import sys

def get_secret(scope: str, key: str) -> str:
    """
    Try to get secret from dbutils if running in Databricks.
    Otherwise, fallback to environment variable or raise an error.
    """
    try:
        # If running inside Databricks notebook or job
        dbutils_value = None
        if 'dbutils' in globals():
            dbutils_value = globals()['dbutils'].secrets.get(scope=scope, key=key)
        elif hasattr(sys.modules.get('__main__'), 'dbutils'):
            # alternate access
            dbutils_value = sys.modules['__main__'].dbutils.secrets.get(scope=scope, key=key)
        
        if dbutils_value:
            return dbutils_value
        
    except Exception:
        # Something failed with dbutils, continue to fallback
        pass

    # Fallback: environment variable
    env_var_key = f"{scope.upper()}__{key.upper()}"
    env_val = os.environ.get(env_var_key)
    if env_val:
        return env_val

    raise RuntimeError(f"Unable to retrieve secret for scope={scope}, key={key}")



# Example usage:
if __name__ == "__main__":
    vault = os.environ.get("KEY_VAULT_NAME", "kvbelivdataprod")
    secret_name = "DLBELIVDATA-NAME"

    try:
        DLBELIVDATA_NAME = get_secret(vault, 'DLBELIVDATA-NAME')
        DLBELIVDATA_KEY_CONNECTION = get_secret(vault, 'DLBELIVDATA-KEY-CONNECTION')
        DLBELIVDATA_CONNECTION = get_secret(vault, 'DLBELIVDATA-CONNECTION')

        # print(f"Retrieved secret value for {secret_name}: {secret_value}")
    except Exception as e:
        print(f"Error retrieving secret: {e}")
