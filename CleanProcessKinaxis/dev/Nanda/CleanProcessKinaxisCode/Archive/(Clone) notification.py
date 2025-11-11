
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

def convert_payload_to_df(record_payload):
        """
        Converts a record payload (JSON string or list of dicts) to a pandas DataFrame.
        
        Args:
            record_payload (str or list): JSON string or list of dictionaries.
        
        Returns:
            pd.DataFrame: A DataFrame representation of the payload.
        """
        try:
            # If input is a string, parse it as JSON
            if isinstance(record_payload, str):
                record_payload = json.loads(record_payload)
            
            # Ensure it's a list of dicts
            if isinstance(record_payload, list) and all(isinstance(i, dict) for i in record_payload):
                df = pd.DataFrame(record_payload)
            else:
                df = pd.DataFrame([{"Invalid Payload": str(record_payload)}])
        except Exception as e:
            df = pd.DataFrame([{"Error": f"Failed to convert payload: {str(e)}"}])
        
        return df



        
def main():
    
    record_payload='[{"component_name": "44004728", "component_site_value": "IDEALSA_100011805"}, {"component_name": "44004726", "component_site_value": "IDEALSA_100011805"}]'
    df_payload = convert_payload_to_df(record_payload)
    print(df_payload)



# Run main when executed directly
if __name__ == "__main__":
    main()
