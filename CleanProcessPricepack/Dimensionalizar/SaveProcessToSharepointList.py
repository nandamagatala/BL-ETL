# Databricks notebook source
# MAGIC %pip install Office365-REST-Python-Client
# MAGIC %pip install office365

# COMMAND ----------

from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.lists.list import List
from office365.runtime.client_request_exception import ClientRequestException
from pyspark.sql.dataframe import DataFrame

# COMMAND ----------

class SaveProcessToSharepointList():
    def __init__(self, url: str, client_id: str, client_secret: str, actual_date: str):
        self.url = url
        self.client_id = client_id
        self.client_secret = client_secret
        self.actual_date = actual_date
        self.ctx = None

    def configureClientContext(self):
        try:
            context_auth = AuthenticationContext(url=self.url)
            context_auth.acquire_token_for_app(client_id=self.client_id, client_secret=self.client_secret)
            
            self.ctx = ClientContext(self.url, context_auth)
            self.ctx.execute_query()
        except Exception as e:
            print(
                f'Error al configurar el cliente',sys.exc_info())
            raise
        
    def getList(self, list_title: str) -> List:
        try:
            return self.ctx.web.lists.get_by_title(list_title)
        except Exception as e:
            print(
                f'Error al obtener la lista {list_title}', sys.exc_info())
            raise
            
    def getItemsByFilter(self, list_sharepoint: List, filter_text: str) -> List:
        try:
            return list_sharepoint.items.filter(filter_text).get_all().execute_query()
        except Exception as e:
            print(
                f'Error al obtener items con el filtro {filter_text}', sys.exc_info())
            raise
            
    def deleteFromList(self, list_sharepoint: List, filter_text: str):
        try:
            items = self.getItemsByFilter(list_sharepoint, filter_text)
            len_items = len(items)
            for item in items:
                item.delete_object()
            self.ctx.execute_batch()
            print(f'Items deleted count: {len_items}')
        except Exception as e:
            print(
                f'Error al hacer el delete en la lista', sys.exc_info())
            raise   
                 
    def insertIntoList(self, list_sharepoint: List, df: DataFrame, items_per_batch: int):
        try:
            items = [row.asDict() for row in df.collect()]
            batch_size = items_per_batch
            current = None
            for i in range(0, len(items), batch_size):
                try:
                    for item in items[i:i+batch_size]:
                        current = item
                        list_sharepoint.add_item(item)
                    self.ctx.execute_batch()
                    print("Batch", i, "succeeded with size", batch_size)
                except ClientRequestException as e:
                   
                    if "The maximum number of bytes allowed" in str(e):
                        batch_size = max(1, batch_size // 2)  # Reduce batch size and retry
                        print(f"Reducing batch size to {batch_size} due to size limit exceeded")
                        continue  # Retry the current batch with a smaller size
                    else:
                        
                        print("item", current )
                        print("otro error")
                        
                        raise  # Reraise exception if it's not related to size limit

        except Exception as e:
            print('Error while inserting into the list', sys.exc_info())
            raise

