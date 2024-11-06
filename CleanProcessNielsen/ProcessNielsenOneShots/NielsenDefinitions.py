import pandas as pd

containers = {
     'P L':'PLASTICO',
     'V I': 'VIDRIO',
     'T B': 'TETRABRICK',
     'S H': 'SACHET',
     'L T': 'L T',
    }

dict_replace = {"ÿ":" ",
                "Ÿ":" ",
                "˙":" ",
                "´":" ",
                "'":" "
               }

kpi_measure={"VALOR ( 000)":0.001,
             "LITROS ( 000)":0.001,
             "LITROS( 000)":0.001,
             "VENTAS EN UNIDADES (IN 000 LITROS)":0.001,
             "VTAS. EN UNIDADES (IN 000)":0.001,
             "VENTAS EN VALOR (IN 000 DOLLAR)":0.001,
             "VTAS. EN VALOR (IN 000 DOLAR)":0.001,
             "VTAS. EN UNIDADES EQ (IN 000 LITROS LT)":0.001,
             "VTAS. EN UNIDADES EQ (IN 000 UNIDADES ES":0.001,
             "PRECIO PROMEDIO POR UNIDAD EQ (IN HECTOL":0.01,
             "SHARE VENTAS UNIDADES EQ. (IN HECTOLITRO":0.01,
             "VTAS. EN UNIDADES EQ (IN HECTOLITROS)":0.01
            }

definition_columnas = {
    # variaciones de mkt_tag
    "mercado":["mkt_tag",str],
    "mercados":["mkt_tag",str],
    "sdesc":["mkt_tag",str], # Variacion de hn & ni 2023-06-30
    "markets":["mkt_tag",str], # variacion de pe energizantes 2024-05-09
    # variaciones de segment
    "segmento":["segment",str],
    "categoria":["segment",str], # variacion de gt 2023-10-16
    "categoría":["segment",str], # variacion de hn cdsd 2023-09-19
    "segmento-4":["segment",str], # variacion de ni jnsd 2024-08-22
    "segmento-5":["segment",str], # variacion de ni jnsd 2024-08-22
    "segmento-6":["segment",str], # variacion de hn jnsd 2023-07-19
    # variaciones de producer
    "fabricante":["producer",str],
    "manufacturer":["producer",str],
    # variaciones de brand
    "marca":["brand",str],
    # variaciones de sub brand
    "submarca":["sub_brand",str],
    "sub brand":["sub_brand",str], # variacion de pe csd 2023-11-03
    # variaciones de calorie rating
    "light/regular":["calorie_rating",str],
    "regular/light":["calorie_rating",str],
    "regular/diet":["calorie_rating",str],
    # variaciones de container
    "envase-1":["container",str],
    "envase":["container",str], # variacion de hn 2023-09-25
    "envases":["container",str], # variacion de gt 2023-10-16
    # variaciones de container 2
    "envases 2":["container_2",str],
    # variaciones de size
    "tamano":["size",str],
    "tamanos":["size",str],
    "contenido":["size",str], # variacion de gt 2023-10-16
    "tamano-29":["size",str], # variacion de hn jnsd 2023-07-19
    "rango de tamano":["size",str], # variacion de pe energizantes 2024-05-09
    # variaciones de flavor
    # 'sabor_n':'flavor',
    "sabor_n":["flavor",str], # variacion de gt 2023-10-16
    "sabor":["flavor",str], # variacion de pe csd 2023-11-03
    # variaciones de periodo
    # 'periodo':'period',
    "periodo":["period","datetime64[ns]"],
    # variaciones de kpi
    "variable":["kpi",str],
    "variables":["kpi",str],
    "kpi":["kpi",str], # variacion de gt 2023-10-16
    "facts":["kpi",str], # Variacion de pe energizantes 2024-05-09
    "sdesc.2":["kpi",str], # Variacion de hn & ni 2023-06-306
    # variaciones de value
    # 'valor':'value',
    "valor":["value",float],
    # Variaciones de level
    "level":["hier_level_tag",str],
    # Variaciones de kpi_tag
    "description":["prod_tag",str], # Variacion de pe energizantes 2024-05-09
    "descrición":["prod_tag",str], # Variacion de pe energizantes 2024-05-09
    "ldsc":["prod_tag",str], # Variacion de pe csd 2023-11-03
}


def getDate(df):
    months = {
        "enero": "1",
        "ene": "1",
        "febrero": "2",
        "feb": "2",
        "marzo": "3",
        "mar": "3",
        "abril": "4",
        "abr": "4",
        "mayo": "5",
        "may": "5",
        "junio": "6",
        "jun": "6",
        "julio": "7",
        "jul": "7",
        "agosto": "8",
        "ago": "8",
        "septiembre": "9",
        "sep": "9",
        "octubre": "10",
        "oct": "10",
        "noviembre": "11",
        "nov": "11",
        "diciembre": "12",
        "dic": "12"
    }
    # Hacer un raplace de "-" a " " para poder separar la fecha
    df['period'] = df['period'].str.replace("-", " ")

    # Hacer un split de la fecha para separar el mes y el año
    df['period'] = df['period'].str.split(" ")

    # Remplazar el mes por el numero del mes
    df['period'] = df['period'].apply(lambda x: [x[0], x[1].lower()])
    df['period'] = df['period'].apply(lambda x: [months[x[0]], x[1]])

    # if x[1] dejar el año como esta, si no, remplazarlo aplicar "20"+x[1]
    df['period'] = df['period'].apply(lambda x: [x[0], "20" + x[1] if len(x[1]) == 2 else x[1]])
    df['period'] = df['period'].apply(lambda x: pd.to_datetime(x[1] + '-' + x[0] + '-01'))

    df["period"] = df['period'].astype("datetime64[ns]")
    df['period'] = df['period'].dt.date
    return df


def find_table_in_excel(df):
    # Cambia el nombre de las columnas
    df.columns = range(df.shape[1])

    # Identifica la primera fila con datos no vacíos
    non_empty_row = df.dropna(how='all').index[0]

    # Identifica la primera columna con datos no vacíos
    non_empty_col = df.dropna(axis=1, how='all').columns[0]

    # Extrae la tabla a partir de la primera fila y columna con datos no vacíos
    table = df.iloc[non_empty_row:, non_empty_col:].dropna(how='all', axis=1).reset_index(drop=True)

    # Asume que la primera fila ahora contiene los encabezados y la define como tal
    new_columns = table.iloc[0].tolist()

    table.columns = new_columns
    table = table.drop(0).reset_index(drop=True)

    # Resetaer el índice
    table.reset_index(drop=True, inplace=True)

    return table