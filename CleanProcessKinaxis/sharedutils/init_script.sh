#!/bin/bash
%fs mkdirs /databricks/log_test/

/databricks/python/bin/python3 /Workspace/Repos/kinaxis_consultor1@be-liv-externos.com/DBCleanProcessBelivDataDev/CleanProcessKinaxis/sharedutils/init_script_synexis.py >> /databricks/log_test/init_script_sh.log 2>&1
# python3 /dbfs/path/to/setup.py >> /dbfs/logs/init.log 2>&1
# echo "starting the library installation !"

# /databricks/python/bin/pip install azure-functions
# /databricks/python/bin/pip install databricks-sql-connector
# /databricks/python/bin/pip install dotenv
# /databricks/python/bin/pip install azure-storage-blob
# /databricks/python/bin/pip install paramiko 
# /databricks/python/bin/pip install pandas
# /databricks/python/bin/pip install fsspec
# /databricks/python/bin/pip install pyarrow
# /databricks/python/bin/pip install openpyxl
# /databricks/python/bin/pip install fastparquet
# /databricks/python/bin/pip install azure-identity azure-keyvault-secrets

# echo "Library installation script completed!"