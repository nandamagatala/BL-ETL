# Library installation script for Databricks cluster init script

import subprocess
import sys
import os

print("Starting the library installation!")

def pip_install(package):
    """Install a package using pip"""
    subprocess.check_call([sys.executable, "-m", "pip", "install"] + package.split())


# Install required libraries
pip_install("azure-functions")
# pip_install("databricks-sql-connector")
# pip_install("python-dotenv")
# pip_install("azure-storage-blob")
# pip_install("paramiko")
# pip_install("pandas")
# pip_install("fsspec")
# pip_install("pyarrow")
# pip_install("openpyxl")
# pip_install("fastparquet")
# pip_install("azure-identity azure-keyvault-secrets")

# %pip install azure-functions
# %pip install databricks-sql-connector
# %pip install dotenv
# %pip install azure-storage-blob
# %pip install paramiko 
# %pip install pandas
# %pip install fsspec
# %pip install pyarrow
# %pip install openpyxl
# %pip install fastparquet
# %pip install azure-identity azure-keyvault-secrets
# # Note: dbutils is not available in cluster init scripts.
# # Alternatives for secret management or file operations in init scripts:
# # - Use environment variables configured in cluster settings.
# # - Use Azure Key Vault with Managed Identity (see Option 2 below).
# # - Use direct file system operations (os, shutil, etc.).
# # - Use Azure SDKs (e.g., azure-identity, azure-keyvault-secrets, azure-storage-blob).


# # Using Azure Key Vault with Managed Identity (Alternative)
# # Uncomment below if you prefer to use Azure Key Vault directly
# # Requirements:
# # 1. Enable system-assigned managed identity on cluster
# # 2. Grant Key Vault access to the managed identity
# # 3. Set KEYVAULT_URL environment variable

# try:
#     token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
#     repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
#     branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

#     test_branch = os.environ.get("TEST_BRANCH") #TEST_SYNEXIS_TAB_FILE  TEST_BRANCH
#     branch = test_branch or branch

#     %pip install git+https://{token}@dev.azure.com/{repo}@{branch}

#     # from azure.identity import DefaultAzureCredential
#     # from azure.keyvault.secrets import SecretClient
    
#     # keyvault_url = os.environ.get("KEYVAULT_URL", "https://kvBelivDataProd.vault.azure.net/")
    
#     # credential = DefaultAzureCredential()
#     # client = SecretClient(vault_url=keyvault_url, credential=credential)
    
#     # token = client.get_secret("LIBRARY-TOOLS-TOKEN").value
#     # repo = client.get_secret("LIBRARY-TOOLS-REPO").value
#     # branch = client.get_secret("LIBRARY-TOOLS-BRANCH").value
#     # test_branch = os.environ.get("TEST_BRANCH")
    
#     # branch = test_branch or branch
    
#     # print(f"Installing custom library from repository: {repo}, branch: {branch}")
#     # pip_install(f"git+https://{token}@dev.azure.com/{repo}@{branch}")
#     # print("Custom library installed successfully!")
    
# except Exception as e:
#     print(f"Error during custom library installation with Key Vault: {e}")

print("Library installation script completed!")
