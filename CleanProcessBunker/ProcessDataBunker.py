# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install azure-storage-blob
%pip install fastparquet
%pip install openpyxl
%pip install pyarrow
%pip install pandas
%pip install fsspec
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from azure.storage.blob import BlobServiceClient
from datetime import datetime,date 
import logging,warnings
import pandas as pd
import sys,io,os
import fsspec
import json
# Variables
from azureconnection import AzureConnection
from librarytools import GlobalLog
warnings.simplefilter("ignore")

# COMMAND ----------

class Settings():
    # ENVIRONMENT
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"
    # STORAGE CLOUD
    DLBELIVDATA_NAME           = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-NAME')
    DLBELIVDATA_KEY_CONNECTION = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-KEY-CONNECTION')
    DLBELIVDATA_CONNECTION     = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    # CONTAINER
    CRUDOS_CONTAINER_NAME     =os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME =os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER=  os.environ.get('LOG_CONTAINER')
    LOG_FILE     =  os.environ.get('LOG_FILE')
    # RUTA
    bunker= "bunker/"

settings = Settings()

GLOBALLOG = GlobalLog(filename="Bunker",
                      fuente='Bunker',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info('Inicio de procesamiento Bunker', ignore=False)

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

# Campañas
diccionario_adsets_dimension = {
    'name': ["mediaId",str],
    'external_id': ["external_id",str],
    'campaign_id': ["campaign_id",str],
    'campaign_external_id': ["campaign_external_id",str],
    'campaign_name': ["adIdCampaignName",str],
    'adset_external_id': ["adset_external_id",str],
    'adset_name': ["adset_name",str],
    #'entity.id': ["",str],
    #'entity.status': ["",str],
    #'entity.id_connection': ["",str],
    #'entity.network_service': ["",str],
    #'entity.network_params.name': ["",str],
    'entity.network_params.campaign_id': ["entity.network_params.campaign_id",str],
    'entity.network_params.campaign_name': ["entity.network_params.campaign_name",str],
    'entity.created': ["entity.created",str],
    'entity.updated': ["entity.updated",str],
    #'entity.disabled': ["",str],
    #'entity.error_exception': ["",str],
    'network': ["network",str],
    'level': ["level",str],
    'account_external_id': ["account_external_id",str],
    'brand': ["brand",str],
    'platform': ["platform",str],
    'report_date': ["report_date",str],
    'year': ["year",int],
}

diccionario_ads_dimension = {
    'name': ["mediaId",str],
    'external_id': ["external_id",str],
    'created_time': ["created_time",str],
    'campaign_id': ["campaign_id",str],
    'campaign_external_id': ["campaign_external_id",str],
    'campaign_name': ["adIdCampaignName",str],
    'adset_id': ["adset_id",str],
    'adset_external_id': ["adset_external_id",str],
    'adset_name': ["adset_name",str],
    'ad_external_id': ["ad_external_id",str],
    'ad_name': ["ad_name",str],
    'description': ["description",str],
    'type': ["type",str],
    'image_url': ["image_url",str],
    'video_url': ["video_url",str],
    'permalink_url': ["permalink_url",str],
    #'effective_object_story_id': ["effective_object_story_id",str],
    #'instagram_media_id': ["instagram_media_id",str],
    #'actor_id': ["actor_id",str],
    #'entity.id': ["entity.id",str],
    'entity.status': ["entity.status",str],
    #'entity.id_connection': ["entity.id_connection",str],
    #'entity.network_service': ["entity.network_service",str],
    #'entity.network_params.name': ["entity.network_params.name",str],
    #'entity.network_params.campaign_id': ["entity.network_params.campaign_id",str],
    #'entity.network_params.campaign_name': ["entity.network_params.campaign_name",str],
    'entity.created': ["entity.created",str],
    'entity.updated': ["entity.updated",str],
    #'entity.disabled': ["entity.disabled",str],
    #'entity.error_exception': ["entity.error_exception",str],
    #'network': ["network",str],
    #'level': ["level",str],
    #'account_external_id': ["account_external_id",str],
    'brand': ["brand",str],
    'platform': ["platform",str],
    'report_date': ["report_date",str],
    'year': ["year",int],
}

diccionario_ads_metrics = {
    'metric': ["metric",str],
    'label': ["label",str],
    #'type': ["type",str],
    #'description': ["description",str],
    'value': ["value",float],
    'value_map': ["valueMap",str],
    #'investment_fee': ["investment_fee",float],
    'name': ["mediaId",str],
    'brand': ["brand",str],
    'platform': ["platform",str],
    'report_date': ["report_date",str],
    'year': ["year",int],
}

diccionario_ads_metrics_total = {
    'brand': ["brand",str],
    'metric': ["metric",str],
    'report_date': ["report_date",str],
    'value': ["value",float],
    'value_map': ["valueMap",str],
    'label': ["label",str],
    'platform': ["platform",str],
    'year': ["year",int],
    #'type': ["type",str],
    #'description': ["description",str],
    #'investment_fee': ["investment_fee",float],
    
}

diccionario_yt_videos_metrics = {
    'metric': ["metric",str],
    'label': ["label",str],
    #'type': ["type",str],
    #'description': ["description",str],
    'value': ["value",float],
    'value_map': ["valueMap",str],
    #'investment_fee': ["investment_fee",float],
    'brand': ["brand",str],
    'platform': ["platform",str],
    'report_date': ["report_date",str],
    "externalMediaId": ["mediaId",str],
    "title": ["title",str],
    'year': ["year",int],
}

diccionario_yt_videos_metrics_totals = {
    'metric': ["metric",str],
    'label': ["label",str],
    #'type': ["type",str],
    #'description': ["description",str],
    'value': ["value",float],
    'value_map': ["valueMap",str],
    #'investment_fee': ["investment_fee",float],
    'brand': ["brand",str],
    'platform': ["platform",str],
    'report_date': ["report_date",str],
    'year': ["year",int],
}

diccionario_yt_videos_media = {
    'title': ["adset_name",str],
    #'instance': ["instance",str],
    #'internalMediaId': ["internalMediaId",int],
    'externalMediaId': ["mediaId",str],
    #'internalAccountId': ["internalAccountId",int],
    #'externalAccountId': ["externalAccountId",str],
    'text': ["description",str],
    'picture': ["image_url",str],
    #'pictureLarge': ["pictureLarge",str],
    'createdTime': ["entity.created",str],
    'type': ["type",str],
    'permalink': ["permalink_url",str],
    'video_url': ["video_url",str],
    #'account.internalId': ["account.internalId",str],
    #'account.externalId': ["account.externalId",str],
    #'account.name': ["account.name",str],
    #'account.verification_status': ["account.verification_status",str],
    #'account.profile_picture': ["account.profile_picture",str],
    #'account.link': ["account.link",str],
    'brand': ["brand",str],
    'platform': ["platform",str],
    'report_date': ["report_date",str],
    'year': ["year",int],
}

# COMMAND ----------

def select_and_convert(df, diccionario):
    # Si la columna "video_url" existe en el diccionario pero no en el dataframe, se crea la columna
    if "video_url" in diccionario.keys() and "video_url" not in df.columns:
        df["video_url"] = None
    # Seleccionar solo las columnas existentes en el diccionario
    df = df[list(diccionario.keys())]
    # Renombrar las columnas
    for key, value in diccionario.items():
        df.rename(columns={key: value[0]}, inplace=True)
        df[value[0]] = df[value[0]].astype(value[1])
    return df

def try_convert_float(value):
    try:
        return float(value)
    except:
        return 0

def metric_to_df(json_metric):
    if isinstance(json_metric, dict):
        list_metric = []
        for key, value in json_metric.items():
            list_metric.append(value)
        json_metric = list_metric
    df_metrics = pd.DataFrame(json_metric)
    if df_metrics.shape[0] > 0:
        df_metrics.reset_index(inplace=True,drop=True)
        df_metrics.drop(columns=["exchange"],inplace=True,errors="ignore")
        df_metrics['value'] = df_metrics['value'].apply(lambda x: try_convert_float(x))
    return df_metrics

def transpose_df(df):
    df = df.T
    df.columns = df.iloc[0]
    df=df[1:]
    df = pd.DataFrame(df.to_records())
    if "index" in df.columns:
        df.drop(columns=["index"],inplace=True)
    df.reset_index(inplace=True,drop=True)
    return df

def keys_to_df(json_keys):
    df_keys = pd.DataFrame(json_keys,index=[0])
    for key, value in json_keys.items():
        if isinstance(value, dict):
            df_keys.drop(columns=[key],inplace=True)
        if isinstance(value, list):
            df_keys.drop(columns=[key],inplace=True)
    df_keys.reset_index(inplace=True,drop=True)
    return df_keys

def keys_level_to_df(json_keys):
    out = pd.DataFrame([])
    for key, value in json_keys.items():
        if not isinstance(value, dict):
            df = pd.DataFrame([{"key":key,"value":value}])
            out = pd.concat([out, df], axis=0)
    out = transpose_df(out)
    return out

def iteration_keys_level_to_df(json_keys,base_name=""):
    out = pd.DataFrame([])
    for key, value in json_keys.items():
        if isinstance(value, dict):
            if len(base_name) > 0:
                i_out = iteration_keys_level_to_df(value,base_name+"."+key)
            else:
                i_out = iteration_keys_level_to_df(value,key)
            if i_out.shape[1] > 0:
                out = pd.concat([out, i_out], axis=1)
        elif isinstance(value, list):
            continue
        else:
            df = pd.DataFrame([{"key":key,"value":value}])
            df = transpose_df(df)
            if len(base_name) > 0:
                df.columns = [base_name + '.' + col for col in df.columns]
            else:
                df.columns = [col for col in df.columns]
            out = pd.concat([out, df], axis=1)
    return out

def iteration_list(json_list,key,operation,id_data):
    # Cantidad de diccionarios en el json
    n_rows = len(json_list)
    # Json a dataframe
    json_df = pd.DataFrame([])
    # Iteracion de diccionarios
    for i in range(n_rows):
        # Asignacion de diccionario
        row = json_list[i]
        # Asignación de la operación a realizar
        if operation == "iteration_keys_level":
            # Comprobación de si existe la key
            if key in row:
                row_df = iteration_keys_level_to_df(row[key])
            # Si no existe la key, se convierte el diccionario completo
            else:
                row_df = iteration_keys_level_to_df(row)
        elif operation == "metric":
            # Comprobación de si existe la key
            if key in row:
                row_df = metric_to_df(row[key])
            else:
            # Si no existe la key, se convierte el diccionario completo
                row_df = metric_to_df(row)
        # Asignación de id a dataframe
        if len(id_data) > 0:
            # Iteración de cuantos id se quieren obtener
            for id in id_data:
                # Asignación de diccionario
                element=row
                # Iteración de cuantos niveles se recorreran hasta llegar al id
                for id_list in id:
                    element=element[id_list[0]]
                    # Comprobación de si se llego al id
                    if id_list == id[-1]:
                        row_df[id_list[0]] = element
        json_df = pd.concat([json_df, row_df], axis=0)
    json_df.reset_index(inplace=True,drop=True)
    return json_df

def add_columns(list_dfs,columns,values):
    for df in list_dfs:
        for column,value in zip(columns,values):
            df[column] = value
    return list_dfs

# COMMAND ----------

##########################################################################################################
# Estructura para facebook_business
# brand_data -> keys_to_df
# groups -> Null
# accounts ->
#   rows ->
#       dimension -> iteration_keys_level_to_df
#       metrics -> metric_to_df
# campaigns ->
#   rows ->
#      dimension -> iteration_keys_level_to_df
#      metrics -> metric_to_df
#   totals -> metric_to_df
# adsets ->
#   rows ->
#      dimension -> iteration_keys_level_to_df
#      metrics -> metric_to_df
#   totals -> metric_to_df
# ads ->
#   rows ->
#      dimension -> iteration_keys_level_to_df
#      metrics -> metric_to_df
#  totals -> metric_to_df

##########################################################################################################

def cleanFacebookBusiness(jsonFacebook,columns,values):
    ##################################################

    # 1. Información de la marca | FacebookBusiness_BrandData -> fb_bd
    fb_bd = keys_to_df(jsonFacebook["brandData"])

    ##################################################

    # 2. Información de las cuentas | FacebookBusiness_Accounts_Rows -> fb_ac_r
    #   2.1 Dimension | FacebookBusiness_Accounts_Rows_Dimension -> fb_ac_r_d
    fb_ac_r_d = iteration_list(jsonFacebook["accounts"]["rows"],"dimension","iteration_keys_level",[])
    #   2.2 Métricas | FacebookBusiness_Accounts_Rows_Metrics -> fb_ac_r_m
    fb_ac_r_m = iteration_list(jsonFacebook["accounts"]["rows"],"metrics","metric",[[["dimension"],["name"]]])

    ##################################################

    # 3. Información de las campañas | FacebookBusiness_Campaigns_Rows -> fb_ca_r
    #   3.1 Dimension | FacebookBusiness_Campaigns_Rows_Dimension -> fb_ca_r_d
    fb_ca_r_d = iteration_list(jsonFacebook["campaigns"]["rows"],"dimension","iteration_keys_level",[])
    #   3.2 Métricas | FacebookBusiness_Campaigns_Rows_Metrics -> fb_ca_r_m
    fb_ca_r_m = iteration_list(jsonFacebook["campaigns"]["rows"],"metrics","metric",[[["dimension"],["name"]]])
    #   3.3 Totales | FacebookBusiness_Campaigns_Totals -> fb_ca_t
    fb_ca_t = metric_to_df(jsonFacebook["campaigns"]["totals"]["metrics"])

    ##################################################

    # 4. Información de los adsets | FacebookBusiness_Adsets_Rows -> fb_ads_r
    #   4.1 Dimension | FacebookBusiness_Adsets_Rows_Dimension -> fb_ad_r_d
    fb_ads_r_d = iteration_list(jsonFacebook["adsets"]["rows"],"dimension","iteration_keys_level",[])
    #   4.2 Métricas | FacebookBusiness_Adsets_Rows_Metrics -> fb_ads_r_m
    fb_ads_r_m = iteration_list(jsonFacebook["adsets"]["rows"],"metrics","metric",[[["dimension"],["name"]]])
    #   4.3 Totales | FacebookBusiness_Adsets_Totals -> fb_ad_t
    fb_ads_t = metric_to_df(jsonFacebook["adsets"]["totals"]["metrics"])

    ##################################################

    # 5. Información de los ads | FacebookBusiness_Ads_Rows -> fb_ad_r
    #   5.1 Dimension | FacebookBusiness_Ads_Rows_Dimension -> fb_ad_r_d
    fb_ad_r_d = iteration_list(jsonFacebook["ads"]["rows"],"dimension","iteration_keys_level",[])
    #   5.2 Métricas | FacebookBusiness_Ads_Rows_Metrics -> fb_ad_r_m
    fb_ad_r_m = iteration_list(jsonFacebook["ads"]["rows"],"metrics","metric",[[["dimension"],["name"]]])
    #   5.3 Totales | FacebookBusiness_Ads_Totals -> fb_ad_t
    fb_ad_t = metric_to_df(jsonFacebook["ads"]["totals"]["metrics"])

    ##################################################
    # 6. Calculos custom
    # 6.1   Calculos custom a las metricas de cada Ad
    for id_ad in list(fb_ad_r_m["name"].unique()):
        # 6.1.1 VTR = video_p100_watched / impressions
        filter_id = fb_ad_r_m.loc[fb_ad_r_m["name"] == id_ad]
        if "video_p100_watched" in filter_id["metric"].values and "impressions" in filter_id["metric"].values:
            video_p100_watched = filter_id["value"].loc[filter_id["metric"] == "video_p100_watched"].values
            impressions = filter_id["value"].loc[filter_id["metric"] == "impressions"].values
            row_id = pd.DataFrame({ "metric":"vtr_calc",
                                    "label": "VTR Calc",
                                    "value": (video_p100_watched[0]/impressions[0])*100,
                                    "name":  filter_id["name"].values[0]
                                  },index=[0])
            # 2 decimal places (useful for percentages)
            row_id["value_map"] = row_id["value"].apply(lambda x: '{:.2f}'.format(x))
            fb_ad_r_m = pd.concat([fb_ad_r_m, row_id], ignore_index=True)
        # 6.1.2 engagement_rate = Actions Post Engagement/Reach * 100
        if "action_post_engagement" in filter_id["metric"].values and "reach" in filter_id["metric"].values:
            actions_post_engagement = filter_id["value"].loc[filter_id["metric"] == "action_post_engagement"].values
            reach = filter_id["value"].loc[filter_id["metric"] == "reach"].values
            row_id = pd.DataFrame({ "metric":"engagement_rate_calc",
                                    "label": "Engagement Rate Calc",
                                    "value": (actions_post_engagement[0]/reach[0])*100,
                                    "name":  filter_id["name"].values[0]
                                  },index=[0])
            # 2 decimal places (useful for percentages)
            row_id["value_map"] = row_id["value"].apply(lambda x: '{:.2f}'.format(x))
            fb_ad_r_m = pd.concat([fb_ad_r_m, row_id], ignore_index=True)
    # 6.2   Calculos custom a las metricas totales
    # 6.2.1 VTR = video_p100_watched / impressions
    if "video_p100_watched" in fb_ad_t["metric"].values and "impressions" in fb_ad_t["metric"].values:
        video_p100_watched = fb_ad_t["value"].loc[fb_ad_t["metric"] == "video_p100_watched"].values
        impressions = fb_ad_t["value"].loc[fb_ad_t["metric"] == "impressions"].values
        row_id = pd.DataFrame({ "metric":"vtr_calc",
                                "label": "VTR Calc",
                                "value": (video_p100_watched[0]/impressions[0])*100
                              },index=[0])
        # 2 decimal places (useful for percentages)
        row_id["value_map"] = row_id["value"].apply(lambda x: '{:.2f}'.format(x))
        fb_ad_t = pd.concat([fb_ad_t, row_id], ignore_index=True)
    # 6.2.2 engagement_rate = Actions Post Engagement/Reach * 100
    if "action_post_engagement" in fb_ad_t["metric"].values and "reach" in fb_ad_t["metric"].values:
        actions_post_engagement = fb_ad_t["value"].loc[fb_ad_t["metric"] == "action_post_engagement"].values
        reach = fb_ad_t["value"].loc[fb_ad_t["metric"] == "reach"].values
        row_id = pd.DataFrame({ "metric":"engagement_rate_calc",
                                "label": "Engagement Rate Calc",
                                "value": (actions_post_engagement[0]/reach[0])*100
                              },index=[0])
        # 2 decimal places (useful for percentages)
        row_id["value_map"] = row_id["value"].apply(lambda x: '{:.2f}'.format(x))
        fb_ad_t = pd.concat([fb_ad_t, row_id], ignore_index=True)
    [fb_bd,fb_ac_r_d,fb_ac_r_m,fb_ca_r_d,fb_ca_r_m,fb_ca_t,fb_ads_r_d,fb_ads_r_m,fb_ads_t,fb_ad_r_d,fb_ad_r_m,fb_ad_t] = add_columns([fb_bd,fb_ac_r_d,fb_ac_r_m,fb_ca_r_d,fb_ca_r_m,fb_ca_t,fb_ads_r_d,fb_ads_r_m,fb_ads_t,fb_ad_r_d,fb_ad_r_m,fb_ad_t],columns,values)
    return fb_bd,fb_ac_r_d,fb_ac_r_m,fb_ca_r_d,fb_ca_r_m,fb_ca_t,fb_ads_r_d,fb_ads_r_m,fb_ads_t,fb_ad_r_d,fb_ad_r_m,fb_ad_t
# Variables:
#    BrandData -> fb_bd
#    Accounts_Rows_Dimension -> fb_ac_r_d
#    Accounts_Rows_Metrics -> fb_ac_r_m
#    Campaigns_Rows_Dimension -> fb_ca_r_d
#    Campaigns_Rows_Metrics -> fb_ca_r_m
#    Campaigns_Totals -> fb_ca_t
#    Adsets_Rows_Dimension -> fb_ads_r_d
#    Adsets_Rows_Metrics -> fb_ads_r_m
#    Adsets_Totals -> fb_ads_t
#    Ads_Rows_Dimension -> fb_ad_r_d
#    Ads_Rows_Metrics -> fb_ad_r_m
#    Ads_Totals -> fb_ad_t

##########################################################################################################
# Estructura para youtube
# youtube -> keys_to_df
# channel_stats -> iteration_keys_level_to_df
# data -> iteration_keys_level_to_df
#   device_types -> normal convert to df
#   source_types -> normal convert to df
#   playback_locations -> normal convert to df
#   videos_top_10 -> normal convert to df
# video_information ->
#   best_videos ->
#       data ->
#           metrics -> metric_to_df | No se usa
#           rows ->
#              dimension -> iteration_keys_level_to_df
#               metrics -> metric_to_df
#           totals -> metric_to_df
# graphics ->
#   followers_by_time ->
#       result -> normal convert to df
#  views ->
#       result -> normal convert to df
#  engagement -> normal convert to df

##########################################################################################################

def cleanYoutube(jsonYoutube,columns,values):
    ##################################################

    # 1. Información general del canal | YouTube_Info -> yt_i
    yt_i = keys_to_df(jsonYoutube)
    #   1.1 Estadísticas del canal | yt_cs
    yt_cs = iteration_keys_level_to_df(jsonYoutube["channel_stats"])
    #   1.2 Información y estadísticas del canal | yt_i + yt_cs -> yt_is
    yt_i.drop(columns=["order_code"],inplace=True)
    yt_is = pd.concat([yt_i, yt_cs], axis=1)

    ##################################################

    # 2. Información de los videos | jsonYoutube -> yt_d
    yt_d = iteration_keys_level_to_df(jsonYoutube["data"])
    #   2.1 Información de los videos por tipo de dispositivo | jsonYoutube_DeviceTypes -> yt_d_dt
    yt_d_dt = pd.DataFrame(jsonYoutube["data"]["device_types"])
    #   2.2 Información de los videos por tipo de fuente | jsonYoutube_SourceTypes -> yt_d_st
    yt_d_st = pd.DataFrame(jsonYoutube["data"]["source_types"])
    #   2.3 Información de los videos por tipo de reproducción | jsonYoutube_PlaybackLocations -> yt_d_pl
    yt_d_pl = pd.DataFrame(jsonYoutube["data"]["playback_locations"])
    #   2.4 Información de los videos por top 10 | jsonYoutube_VideosTop10 -> yt_d_vt10
    yt_d_vt10 = pd.DataFrame(jsonYoutube["data"]["videos_top_10"])

    ##################################################

    # 3. Información de los mejores videos | Youtube_VideoInformation_BestVideos_Data_Rows_Dimension -> yt_vi_bv_d_r_d , Youtube_VideoInformation_BestVideos_Data_Rows_Metrics -> yt_vi_bv_d_r_m
    yt_vi_bv_d_r_d = iteration_list(jsonYoutube["video_information"]["best_videos"]["data"]["rows"],"dimension","iteration_keys_level",[])
    yt_vi_bv_d_r_m = iteration_list(jsonYoutube["video_information"]["best_videos"]["data"]["rows"],"metrics","metric",[[["dimension"],["externalMediaId"]],[["dimension"],["title"]]])
    #   3.1 Métricas de los mejores videos | Youtube_VideoInformation_BestVideos_Data_Totals -> yt_vi_bv_d_t
    yt_vi_bv_d_t = metric_to_df(jsonYoutube["video_information"]["best_videos"]["data"]["totals"])

    ##################################################

    # 4. Información de los gráficos
    #    4.1 Seguidores por tiempo | Youtube_Graphics_FollowersByTime_Result -> yt_g_fw
    yt_g_fw = pd.DataFrame(jsonYoutube["graphics"]["followers_by_time"]["result"])
    #   4.2 Vistas | Youtube_Graphics_Views_Result -> yt_g_v_r
    yt_g_v  = pd.DataFrame(jsonYoutube["graphics"]["views"]["result"])
    #   4.3 Engagement | Youtube_Graphics_Engagement -> yt_g_e
    yt_g_e  = pd.DataFrame(jsonYoutube["graphics"]["engagement"])
    [yt_is,yt_d,yt_d_dt,yt_d_st,yt_d_pl,yt_d_vt10,yt_vi_bv_d_r_d,yt_vi_bv_d_r_m,yt_vi_bv_d_t,yt_g_fw,yt_g_v,yt_g_e] = add_columns([yt_is,yt_d,yt_d_dt,yt_d_st,yt_d_pl,yt_d_vt10,yt_vi_bv_d_r_d,yt_vi_bv_d_r_m,yt_vi_bv_d_t,yt_g_fw,yt_g_v,yt_g_e],columns,values)
    return yt_is,yt_d,yt_d_dt,yt_d_st,yt_d_pl,yt_d_vt10,yt_vi_bv_d_r_d,yt_vi_bv_d_r_m,yt_vi_bv_d_t,yt_g_fw,yt_g_v,yt_g_e

# Variables:
#   Info -> yt_i
#   ChannelStats -> yt_cs
#   InfoStats -> yt_is
#   Data -> yt_d
#   DeviceTypes -> yt_d_dt
#   SourceTypes -> yt_d_st
#   PlaybackLocations -> yt_d_pl
#   VideosTop10 -> yt_d_vt10
#   VideoInformation_BestVideos_Data_Rows_Dimension -> yt_vi_bv_d_r_d
#   VideoInformation_BestVideos_Data_Rows_Metrics -> yt_vi_bv_d_r_m
#   VideoInformation_BestVideos_Data_Totals -> yt_vi_bv_d_t
#   Graphics_FollowersByTime_Result -> yt_g_fw
#   Graphics_Views_Result -> yt_g_v
#   Graphics_Engagement -> yt_g_e

# COMMAND ----------

Dias = 2
lista=azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.bunker,extension='json')

e_df = pd.DataFrame([])
df_media_data,df_ads_metrics,df_ads_metrics_totals = e_df.copy(),e_df.copy(),e_df.copy()
fechaA=None
for file in lista:
    df_fb_ad_data,df_fb_ad_metrics,df_fb_ad_metrics_totals = e_df.copy(),e_df.copy(),e_df.copy()
    df_yt_videos_metrics,df_yt_videos_metrics_totals,df_yt_videos_media = e_df.copy(),e_df.copy(),e_df.copy()
    print('________   ' + file+ '   ________')
    fechaPath=file.split('/')[1:4]
    fechaPath[1] = fechaPath[1].zfill(2)
    fechaPath[2] = fechaPath[2].zfill(2)
    fechaPath = "".join(fechaPath)
    fechaPath=pd.to_datetime(fechaPath,format='%Y%m%d')

    jsonBrand = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    try:
        list_days = jsonBrand["sentiment"]["public_comments"]["evolution"]["graph"]["xAxis"]["categories"][0]
        report_date = pd.to_datetime(list_days, format='%d/%m/%Y')
    except:
        print("Report date no encontrada")
        continue

    brandName = jsonBrand['brand']['name']
    print("    ->"+brandName)

    # Facebook Business
    jsonFb = jsonBrand['available_media']['facebook_business']
    if jsonFb != False:
        print("        ->Facebook Business")
        key = list(jsonFb.keys())[0]
        fb_bd,fb_ac_r_d,fb_ac_r_m,fb_ca_r_d,fb_ca_r_m,fb_ca_t,fb_ads_r_d,fb_ads_r_m,fb_ads_t,fb_ad_r_d,fb_ad_r_m,fb_ad_t = cleanFacebookBusiness(jsonFb[f"{key}"],
                                                                                                                                                 ["brand","platform","report_date","year"],
                                                                                                                                                 [brandName,"Facebook Business",report_date,report_date.year])
        # Ads Dimension
        if fb_ads_r_d.shape[0] > 0:
            df_fb_ad_r_d = select_and_convert(fb_ad_r_d, diccionario_ads_dimension)
            # Concatenar con el dataframe general
            df_fb_ad_data = pd.concat([df_fb_ad_data,df_fb_ad_r_d],axis=0)
        # Ads Metrics
        if fb_ads_r_m.shape[0] > 0:
            df_fb_ad_r_m = select_and_convert(fb_ad_r_m, diccionario_ads_metrics)
            df_fb_ad_r_m["title"] = df_fb_ad_r_m["mediaId"].apply(lambda x: x.split(" - ")[1])
            # Concatenar con el dataframe general
            df_fb_ad_metrics = pd.concat([df_fb_ad_metrics,df_fb_ad_r_m],axis=0)
        # Ads Totals
        if fb_ad_t.shape[0] > 0:
            df_fb_ad_t = select_and_convert(fb_ad_t, diccionario_ads_metrics_total)
            # Concatenar con el dataframe general
            df_fb_ad_metrics_totals = pd.concat([df_fb_ad_metrics_totals,df_fb_ad_t],axis=0)


    # Youtube
    try:
        jsonYoutube = jsonBrand['available_media']['youtube']
    except:
        jsonYoutube = False
    if jsonYoutube != False:
        print("        ->Youtube")
        yt_is,yt_d,yt_d_dt,yt_d_st,yt_d_pl,yt_d_vt10,yt_vi_bv_d_r_d,yt_vi_bv_d_r_m,yt_vi_bv_d_t,yt_g_fw,yt_g_v,yt_g_e = cleanYoutube(jsonYoutube,
                                                                                                                                     ["brand","platform","report_date","year"],
                                                                                                                                     [brandName,"Youtube",report_date,report_date.year])
        # Youtube Videos Rows Metrics
        if yt_vi_bv_d_r_m.shape[0] > 0:
            df_yt_vi_bv_d_r_m = select_and_convert(yt_vi_bv_d_r_m, diccionario_yt_videos_metrics)
            # Concatenar con el dataframe general
            df_yt_videos_metrics = pd.concat([df_yt_videos_metrics,df_yt_vi_bv_d_r_m],axis=0)
        # Youtube Videos Totals Metrics
        if yt_vi_bv_d_t.shape[0] > 0:
            df_yt_vi_bv_d_t = select_and_convert(yt_vi_bv_d_t, diccionario_yt_videos_metrics_totals)
            # Concatenar con el dataframe general
            df_yt_videos_metrics_totals = pd.concat([df_yt_videos_metrics_totals,df_yt_vi_bv_d_t],axis=0)
        if yt_vi_bv_d_r_d.shape[0] > 0:
            yt_vi_bv_d_r_d["video_url"] = yt_vi_bv_d_r_d["permalink"]
            df_yt_vi_bv_d_r_d = select_and_convert(yt_vi_bv_d_r_d, diccionario_yt_videos_media)
            # Concatenar con el dataframe general
            df_yt_videos_media = pd.concat([df_yt_videos_media,df_yt_vi_bv_d_r_d],axis=0)

    if fechaA!=fechaPath:
        df_media_data,df_ads_metrics,df_ads_metrics_totals = e_df.copy(),e_df.copy(),e_df.copy()

    fechaA=fechaPath

    filePath = file[:-len(file.split('/')[-1])]
    df_media_data_iteration = pd.concat([df_fb_ad_data,df_yt_videos_media],axis=0)
    df_media_data = pd.concat([df_media_data,df_media_data_iteration],axis=0)
    print(df_media_data.shape)
    azureConnection.upload_dataframe(df_media_data,filePath+"mediaDetails",settings.PROCESADOS_CONTAINER_NAME)
    df_ads_metrics_iteration = pd.concat([df_fb_ad_metrics,df_yt_videos_metrics],axis=0)
    df_ads_metrics = pd.concat([df_ads_metrics,df_ads_metrics_iteration],axis=0)
    azureConnection.upload_dataframe(df_ads_metrics,filePath+"metricsTotalsMedia",settings.PROCESADOS_CONTAINER_NAME)
    df_ads_metrics_totals_iteration = pd.concat([df_fb_ad_metrics_totals,df_yt_videos_metrics_totals],axis=0)
    df_ads_metrics_totals = pd.concat([df_ads_metrics_totals,df_ads_metrics_totals_iteration],axis=0)
    azureConnection.upload_dataframe(df_ads_metrics_totals,filePath+"metricsTotals",settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

#yt_is
#yt_d
#yt_d_dt
#yt_d_st
#yt_d_pl
#yt_d_vt10
#yt_vi_bv_d_r_d
#yt_vi_bv_d_r_m
#yt_vi_bv_d_t
#yt_g_fw
#yt_g_v
#yt_g_e

# COMMAND ----------

GLOBALLOG.info('Fin de procesamiento Bunker', ignore=False)
