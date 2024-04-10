# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import os
import sys
import fsspec
import pandas as pd
from pymongo import MongoClient
from librarytools import GlobalLog
from datetime import datetime
from azure.storage.blob import BlobClient, BlobServiceClient

# COMMAND ----------

# Configura para Mongodb
host = os.environ.get('COSMOS_HOST')#'beliv-cosmos.mongo.cosmos.azure.com'
port = os.environ.get('COSMOS_PORT')#10255 
database_name = os.environ.get('COSMOS_DATABASE_NAME')#'beliv'
collection_name = os.environ.get('COSMOS_COLLECTION_NAME')#'innovation'
cosmosMasterKey = os.environ.get("COSMOS_MASTER_KEY")
uri = f"mongodb://{host}:{port}/?ssl=true"
cosmos_username=os.environ.get('COSMOS_USERNAME')#"beliv-cosmos"

client = MongoClient(uri, username=cosmos_username, password=cosmosMasterKey)
db = client[database_name]
collection = db[collection_name]

#Configuraciones adicionales:
container= os.environ.get('CONTAINER_NAME')#"zona-procesados"
path_data=os.environ.get('PATH_DATA')#"ryd/tech/innovation/"
actual_date = datetime.today().strftime('%Y/%m/%d')
dl_connection_data= os.environ.get('DL_CONNECTION_DATA')#"DefaultEndpointsProtocol=https;AccountName=dlbelivdataprod;AccountKey=RvATTFM6WOKosdVRYx6750rySSj/zbsCKnyPULftDECHzO+WLofKo8Dez8tN0BOXLlzqliSEUBhR+AStIW7Rwg==;EndpointSuffix=core.windows.net"
blob_service_client = BlobServiceClient.from_connection_string(dl_connection_data)
innovation_table_name="beliv_dev.`r&d`.innovation"


# COMMAND ----------

columns=[['_id','id'],
['name','name'],
['description','description'],
['usefulLife','useful_life'],
['innovationType','innovation_type'],#object added
['strategy','strategy'],#object
['doses','doses'],
['cost','cost'],
['moq','moq'],
['incoterm','incoterm'],#object
['leadtime','leadtime'],
['claims','claims'],
['keywords','keywords'],
['observation','observation'],
['ft','ft'],
['technicalInformation','technical_information'],
['clinicalStudy','clinical_study'],
['muestraFisica','muestra_fisica'],
['patent','patent'],
['status','status'],#object added
['certification','certification'],#object
['origin','origin'],
['region','region'],
['functionality','functionality'],#object
['productCategory','product_category'],#object
['innovationFile','innovation_file'],
['innovationSupplier','innovation_supplier'],
['technologicalFunction','technological_function'],#object
['companyId','company_id'],
['createdAt','created_at'],
['createdUserId','created_user_id'],
['updatedAt','updated_at'],
['belivResults','beliv_results'],
['regulation','regulation'],#object
['url','url'],
['_class','class']]

objects= ["innovationType","strategy","incoterm","keywords","status","certification","functionality","productCategory","innovationFile","innovationSupplier","technologicalFunction","regulation"]

# COMMAND ----------

types = []
innovationFile=[]

# COMMAND ----------

def convertObjects(obj_name, id_innovation, dict_obj):
    if dict_obj is None:
        return None
    if obj_name == 'innovationType':
        innovation_type = {
            "innovation_type_name" : dict_obj["name"],
            "innovation_type_name_english": dict_obj["nameEnglish"]
        }
        return innovation_type
    elif obj_name == "status":
        return {
            "status_name": dict_obj.get("name"),
            "status_name_english": dict_obj.get("nameEnglish"),
            "status_code": dict_obj.get("code")
        }
    elif obj_name == "innovationSupplier":
        suppliers = [obj.get("name") for obj in dict_obj]
        sourcing = [obj.get("sourcing"," ") for obj in dict_obj if obj.get("sourcing") in obj]
        emails = [contact.get("email") for obj in dict_obj for contact in obj.get("supplierContacts") if contact.get("email")]
        phone = [contact.get("phone") for obj in dict_obj for contact in obj.get("supplierContacts") if contact.get("phone")]
        names = [contact.get("person").get("name") for obj in dict_obj for contact in obj.get("supplierContacts") if contact.get("person")]
        position = [contact.get("position").get("name") for obj in dict_obj for contact in obj.get("supplierContacts") if contact.get("position")]
        return {
            "supplier" : "; ".join(suppliers),
            "sourcing" : "; ".join(sourcing),
            "email": "; ".join(emails),
            "phone": "; ".join(phone),
            "supplier_contact_names": "; ".join(names),
            "supplier_contact_position" : "; ".join(position)
        }
    elif obj_name == "keywords":
        keys = [keyword for keyword in dict_obj]
        return {
            obj_name: "; ".join(keys)
        }
    elif obj_name == "regulation":
        names = [obj.get("name") for obj in dict_obj]
        return {
            "regulation": "; ".join(names)
        }
    elif obj_name== "productCategory":
        names = [obj.get("name") for obj in dict_obj]
        return {
            "product_category": "; ".join(names)
        }
    elif obj_name == "innovationFile":
        for ifile in dict_obj:
            file_obj = {
                "id_innovation": str(id_innovation),
                "url": ifile.get("url"),
                "name": ifile.get("name"),
                "status": ifile.get("status"),
                "file_type_name": ifile.get("fileType").get("name"),
                "file_type_name_english": ifile.get("fileType").get("nameEnglish")
            }
            innovationFile.append(file_obj)
    else:
        for field in dict_obj:
            type_obj = {
                "id": field.get("_id"),
                "id_innovation": str(id_innovation),
                "field": obj_name,
                "name": field.get("name"),
                "name_english": field.get("nameEnglish"),
                "code": field.get("code")
            }
            types.append(type_obj)

    return None


# COMMAND ----------

created = None
try:
    dates = spark.sql(f"select max(created_at) as created, max(update_at) as updated from {innovation_table_name}")
    for row in dates.collect():
        created = row["created"]
        updated = row["updated"]

    print(created, updated)
except Exception as e:
    print(e)
    # sys.exc_info()
    
if created:
    created_da = datetime.strptime(created, "%Y-%m-%d")
    updated_da = datetime.strptime(updated, "%Y-%m-%d %H:%M:%S") if updated else datetime.now()
    selected_date = created_da if created_da < updated_da else updated_da
    selected_date = selected_date.strftime('%Y-%m-%d')
    myquery = { 
               "$or" : [
                   {"createdAt": {"$gt": selected_date}},
                   {"updatedAt": {"$gt": selected_date}}
                   ]
               }
    mydoc = collection.find(myquery)
else:
    mydoc = collection.find()

docs = list(mydoc)
print(len(docs))
result=[]

for documento in docs:
    new_doc = {}
    for column in columns:
        if column[0] in objects:
            obj_to_add = convertObjects(column[0], documento["_id"], documento.get(column[0]))
            if obj_to_add:
                new_doc = {**new_doc, **obj_to_add}
        
        elif column[0] in documento.keys():
            if column[0] == '_id':
                new_doc[column[1]] = str(documento.get(column[0]))
            else:
                new_doc[column[1]] = documento.get(column[0])
        
        else:
            new_doc[column[1]] = None
    result.append(new_doc)


# COMMAND ----------

print("result")
print(len(result))
print("innovationFile")
print(len(innovationFile))
print("types")
print(len(types))

# COMMAND ----------


result_df = pd.DataFrame(result)
print(result_df.shape)

blob_client = blob_service_client.get_blob_client(container=container, blob=(path_data + actual_date + '/innovation.parquet'))
# Process to save data in zona-procesados
result_df.to_parquet("memory://result.parquet",index=False)
with fsspec.open("memory://result.parquet", 'rb') as file:
    df_parquet = file.read()
    blob_client.upload_blob(df_parquet, overwrite=True)

result_df.head(10)

# COMMAND ----------

types_df = pd.DataFrame(types)
print(types_df.shape)

blob_client = blob_service_client.get_blob_client(container=container, blob=f'{path_data}{actual_date}/types.parquet')
# Process to save data in zona-procesados
types_df.to_parquet("memory://types.parquet",index=False)
with fsspec.open("memory://types.parquet", 'rb') as file:
    df_parquet = file.read()
    blob_client.upload_blob(df_parquet, overwrite=True)

types_df.head()

# COMMAND ----------

innovationFile_df = pd.DataFrame(innovationFile)
print(innovationFile_df.shape)

blob_client = blob_service_client.get_blob_client(container=container, blob=f'{path_data}{actual_date}/innovationFile.parquet')
# Process to save data in zona-procesados
innovationFile_df.to_parquet("memory://Ifile.parquet",index=False)
with fsspec.open("memory://Ifile.parquet", 'rb') as file:
    df_parquet = file.read()
    blob_client.upload_blob(df_parquet, overwrite=True)

innovationFile_df.head()
