# Databricks notebook source
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install fastparquet
# MAGIC %pip install openpyxl
# MAGIC %pip install pyarrow
# MAGIC %pip install pandas

# COMMAND ----------

from azure.storage.blob import BlobServiceClient
from datetime import datetime,date
import pandas as pd
import sys,io,os
import warnings
import logging
import json
# Variables
from generales import AzureConnection
from generales import GlobalLog
warnings.simplefilter("ignore")

# COMMAND ----------

class Settings():
    # STORAGE CLOUD
    DLBELIVDATA_NAME            =os.environ.get('DLBELIVDATA_NAME')
    DLBELIVDATA_KEY_CONNECTION  =os.environ.get('DLBELIVDATA_KEY_CONNECTION')
    DLBELIVDATA_CONNECTION      =os.environ.get('DLBELIVDATA_CONNECTION')
    # CONTAINER
    CRUDOS_CONTAINER_NAME     =os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME =os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER=  os.environ.get('LOG_CONTAINER')
    LOG_FILE     =  os.environ.get('LOG_FILE')
    # RUTA
    bunker= "bunker/"

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG=GlobalLog(STORAGE_DLBELIVDATA_CONNECTION=settings.DLBELIVDATA_CONNECTION,
                    LOG_CONTAINER=settings.LOG_CONTAINER,
                    LOG_FILE=settings.LOG_FILE,
                    actual_date=actual_date,
                    fuente='Bunker')

GLOBALLOG.info(msg='Inicio de procesamiento Bunker',ignore=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

BRANDS = [
    "Guitig_EC",
    "Tropical_EC",
    "220v_EC",
    "Frutaris_EC",
    "220_PE",
    "PETIT_USA",
    "Ting_UK",
    "Citric_AR",
    "Citric_CL",
    "Salutaris_GT",
    "Toma_Aqua",
    "Petit_GT",
    "Fruta_Fresca_GT",
    "OCA",
    "Ting_US",
    "Old_Jamaica_UK",
    "TESALIA_CONTIGO",
    "BE-LIV_COMPANY",
    "PURE_WATER_EC",
    "Citric_UY",
    "Mi_Naranjada",
    "Grapette",
    "Big_Easy",
    "Quintuplesec"
]

PLATFORMS = [
    "facebookads",
    "instagramads",
    "googleads"
    "displaygoogle",
    "searchgoogle",
    "youtubegoogle",
    "twitterads",
    "crossnetworkgoogle"
]

STATS_PLATFORMS = [
    #"facebook",
    #"youtube"
]

BUSSINESS_PLATFORMS = [
    "facebook_business",
    #"instagramads"
]

# COMMAND ----------

def try_convert_float(value):
    try:
        return float(value)
    except:
        return 0

# COMMAND ----------

class CleanProcess():
    def __init__(self, jsonBrand):
        self.jsonBrand = jsonBrand

    def processData(self):
        try:
            bunker = self.jsonBrand
            available_media = bunker['available_media']

            list_days = bunker["sentiment"]["public_comments"]["evolution"]["graph"]["xAxis"]["categories"][0]
            period = pd.to_datetime(list_days, format='%d/%m/%Y')

            df_availableMedia = pd.DataFrame({})
            for key in available_media.keys():
                if type(available_media[key]) is dict and key in PLATFORMS:
                    number = list(available_media[key].keys())[0]
                    metrics = available_media[key][number]['ads']['totals']['metrics']
                    for metric in metrics:
                        df_availableMedia = pd.concat([
                                            df_availableMedia,
                                            pd.DataFrame({
                                                'brand': [bunker['brand']['name']],
                                                'platform': [key],
                                                'metric': [metrics[metric]['metric']],
                                                'label': [metrics[metric]['label']],
                                                'value': [metrics[metric]['value']],
                                                'period': [period],
                                                'ingest_date': [datetime.today().strftime('%Y-%m-%d')],
                                                'year': [period.year]
                                            })
                                        ], ignore_index=True)

            df_adsMetrics = pd.DataFrame({})
            for key in available_media.keys():
                if type(available_media[key]) is dict and key in STATS_PLATFORMS:
                    posts = available_media[key]['posts']['ads_by_post']['data']['rows']
                    for post in posts:
                        ads_by_post = post["ads"]
                        for ad in ads_by_post:
                            base_metric = pd.DataFrame({'brand': [bunker['brand']['name']],
                                                        'platform': [key],
                                                        'idAd': [ad['dimension']['id']],
                                                        'adNameId': [ad['dimension']['name']],
                                                        'campaignName': [ad['dimension']['campaign_name']],
                                                        'adDescription': [ad['dimension']['description']],
                                                        'permalinkUrl': [ad['dimension']['permalink_url']],
                                                        'type': [ad['dimension']['type']],
                                                        'videoUrl': [ad['dimension']['video_url'] if 'video_url' in ad['dimension'] else ""],
                                                        'image_url': [ad['dimension']['image_url'] if 'image_url' in ad['dimension'] else ""],
                                                        'period': [period],
                                                        'ingest_date': [datetime.today().strftime('%Y-%m-%d')],
                                                        'year': [period.year]
                                                        })
                            for metricAd in ad["metrics"]:
                                temp_metric = base_metric.copy()
                                temp_metric['metric'] = ad["metrics"][metricAd]['metric']
                                temp_metric['label'] = ad["metrics"][metricAd]['label']
                                temp_metric['value'] = ad["metrics"][metricAd]['value']
                                temp_metric['valueMap'] = ad["metrics"][metricAd]['value_map']
                                df_adsMetrics = pd.concat([df_adsMetrics, temp_metric], ignore_index=True)

            for key in available_media.keys():
                if type(available_media[key]) is dict and key in BUSSINESS_PLATFORMS:
                    number = list(available_media[key].keys())[0]
                    ads = available_media[key][number]['ads']["rows"]
                    for ad in ads:
                        base_metric = pd.DataFrame({'brand': [bunker['brand']['name']],
                                                    'platform': [key],
                                                    'idAd': [ad['dimension']['id']],
                                                    'adNameId': [ad['dimension']['name']],
                                                    'campaignName': [ad['dimension']['campaign_name']],
                                                    'adDescription': [ad['dimension']['description'] if 'description' in ad['dimension'] else ""],
                                                    'permalinkUrl': [ad['dimension']['permalink_url']],
                                                    'type': [ad['dimension']['type']],
                                                    'videoUrl': [ad['dimension']['video_url'] if 'video_url' in ad['dimension'] else ""],
                                                    'image_url': [ad['dimension']['image_url'] if 'image_url' in ad['dimension'] else ""],
                                                    'period': [period],
                                                    'ingest_date': [datetime.today().strftime('%Y-%m-%d')],
                                                    'year': [period.year]
                                                    })
                        for metricAd in ad["metrics"]:
                            temp_metric = base_metric.copy()
                            temp_metric['metric'] = ad["metrics"][metricAd]['metric']
                            temp_metric['label'] = ad["metrics"][metricAd]['label']
                            temp_metric['value'] = ad["metrics"][metricAd]['value']
                            temp_metric['valueMap'] = ad["metrics"][metricAd]['value_map']
                            df_adsMetrics = pd.concat([df_adsMetrics, temp_metric], ignore_index=True)
                        # VTR = video_p100_watched / impressions
                        if 'video_p100_watched' in ad["metrics"] and 'impressions' in ad["metrics"]:
                            temp_metric = base_metric.copy()
                            temp_metric['metric'] = 'Calc_VTR'
                            temp_metric['label'] = 'Calc VTR'
                            temp_metric['value'] = (ad["metrics"]['video_p100_watched']['value'] / ad["metrics"]['impressions']['value']) * 100
                            temp_metric['valueMap'] = temp_metric['value'].apply(lambda x: '{:,}'.format(x))
                            df_adsMetrics = pd.concat([df_adsMetrics, temp_metric], ignore_index=True)

            df_adsMetricsTotals = pd.DataFrame({})
            for key in available_media.keys():
                if type(available_media[key]) is dict and key in BUSSINESS_PLATFORMS:
                    number = list(available_media[key].keys())[0]
                    totalMetrics = available_media[key][number]['ads']["totals"]
                    base_metric = pd.DataFrame({'brand': [bunker['brand']['name']],
                                                'platform': [key],
                                                'period': [period],
                                                'ingest_date': [datetime.today().strftime('%Y-%m-%d')],
                                                'year': [period.year]
                                                })
                    for totalM in totalMetrics["metrics"]:
                        temp_metric = base_metric.copy()
                        temp_metric['metric'] = totalMetrics["metrics"][totalM]['metric']
                        temp_metric['label'] = totalMetrics["metrics"][totalM]['label']
                        temp_metric['value'] = totalMetrics["metrics"][totalM]['value']
                        temp_metric['valueMap'] = totalMetrics["metrics"][totalM]['value_map']
                        df_adsMetricsTotals = pd.concat([df_adsMetricsTotals, temp_metric], ignore_index=True)
                    # VTR = video_p100_watched / impressions
                    if 'video_p100_watched' in totalMetrics["metrics"] and 'impressions' in totalMetrics["metrics"]:
                        temp_metric = base_metric.copy()
                        temp_metric['metric'] = 'Calc_VTR'
                        temp_metric['label'] = 'Calc VTR'
                        temp_metric['value'] = (totalMetrics["metrics"]['video_p100_watched']['value'] / totalMetrics["metrics"]['impressions']['value']) * 100
                        temp_metric['valueMap'] = temp_metric['value'].apply(lambda x: '{:,}'.format(x))
                        df_adsMetricsTotals = pd.concat([df_adsMetricsTotals, temp_metric], ignore_index=True)
                    # Engagement Rate = Actions post engagement / Reach
                    if 'actions.post_engagement' in ad["metrics"] and 'reach' in ad["metrics"]:
                        temp_metric = base_metric.copy()
                        temp_metric['metric'] = 'Calc_Engagement_Rate'
                        temp_metric['label'] = 'Calc Engagement Rate'
                        temp_metric['value'] = (ad["metrics"]['actions.post_engagement']['value'] / ad["metrics"]['reach']['value']) * 100
                        temp_metric['valueMap'] = temp_metric['value'].apply(lambda x: '{:,}'.format(x))
                        df_adsMetricsTotals = pd.concat([df_adsMetricsTotals, temp_metric], ignore_index=True)

            df_adsMetrics["adName"]= df_adsMetrics["adNameId"].str.split(" - ").str[1]
            df_adsMetrics['value'] = df_adsMetrics['value'].apply(lambda x: try_convert_float(x))
            df_availableMedia['value'] = df_availableMedia['value'].apply(lambda x: try_convert_float(x))
            df_adsMetricsTotals['value'] = df_adsMetricsTotals['value'].apply(lambda x: try_convert_float(x))
            return df_availableMedia, df_adsMetrics, df_adsMetricsTotals
        except Exception as e:
            print(ad["metrics"][metricAd]['metric'])
            print(ad["metrics"][metricAd]['label'])
            print(ad["dimension"])

# COMMAND ----------

Dias=15
lista = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.bunker,extension='json')

df_adsMetricsBrands,df_availableMediaBrands,df_adsMetricsTotalsBrands = pd.DataFrame({}),pd.DataFrame({}),pd.DataFrame({})
for file in lista:
    if "Guitig_EC" not in file:
        continue
    print('________   ' + file+ '   ________')
    jsonBrand = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    cleanBunker = CleanProcess(jsonBrand)
    df_availableMedia,df_adsMetrics,df_adsMetricsTotals = cleanBunker.processData()
    df_adsMetricsBrands = pd.concat([df_adsMetricsBrands, df_adsMetrics], ignore_index=True)
    df_availableMediaBrands = pd.concat([df_availableMediaBrands, df_availableMedia], ignore_index=True)
    df_adsMetricsTotalsBrands = pd.concat([df_adsMetricsTotalsBrands, df_adsMetricsTotals], ignore_index=True)

#azureConnection.upload_dataframe(df_adsMetricsBrands,"availableMedia",settings.PROCESADOS_CONTAINER_NAME)
#azureConnection.upload_dataframe(df_availableMediaBrands,"adsMetrics",settings.PROCESADOS_CONTAINER_NAME)
#azureConnection.upload_dataframe(df_adsMetricsTotalsBrands,"adsMetricsTotals",settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info(msg='Fin de procesamiento Bunker',ignore=True,zonaDestino='zona-procesados',origen='zona-crudos')
