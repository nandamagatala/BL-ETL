# Documentación Técnica - Limpieza
## Fuente: Nielsen RD

### 🔎 Origen de datos

| | |
|--------------|-----------------------------------------------------------------------|
| Fuente       | Nielsen – República Dominicana (JNDS) |
| Tipo de origen       | Excel |
| Referencia       | nielsen/nielsen_migracion/RD/JNDS/ |
| Extracción   | Email |
| Formato      | .xlsx |
| Periodicidad | Bajo modificación |
| Flujo        | https://adb-2702793180102599.19.azuredatabricks.net/jobs/758007756737571?o=2702793180102599 |

---

### 📔 Extracción de origen

| | |
|--------------|-----------------------------------------------------------------------|
| Herramienta utilizada       | Logic App                                              |
| Horario de extracción       | Bajo modificación                                      |
| Periodicidad                | Bajo modificación                                      |

#### Descripción

1. Logic App deposita el archivo Excel en el contenedor **CRUDOS** de Azure Blob Storage.
2. El notebook identifica dinámicamente el archivo del día usando la ruta `nielsen/nielsen_migracion/RD/JNDS/{YYYY/MM/DD}/`.
3. Se descarga el archivo `.xlsx` desde Blob Storage y se procesa en memoria.

---

### 🫧 Limpieza de la data

| | |
|--------------|-----------------------------------------------------------------------|
| Lenguaje de programación       | Python                                             |
| Horario de limpieza            | Bajo modificación                                  |
| Periodicidad                   | Bajo modificación                                  |
| Formato de almacenamiento      | Parquet                                            |

#### Descripción

1. Se detecta dinámicamente la fila de encabezado buscando la columna **"Markets"**.
2. Se eliminan filas informativas (Exportado, Copyright, Terms & Conditions, etc.) y filas completamente vacías.
3. Se renombran columnas estándar, se realiza un `melt` para normalizar KPIs (formato largo) y se convierte el campo `period` a formato ISO datetime (`YYYY-MM-01T00:00:00.000Z`).
4. Se tipifica la columna `value` como numérica.
5. Se agregan columnas técnicas y de gobierno:
   - `base`
   - `geographical_base`
   - `country`
   - `report_date`
   - `file_code`
6. Se calculan niveles jerárquicos (`hier_level_num`, `hier_level_tag`) según profundidad de atributos (segmento → sabor).
7. Se genera archivo final en formato **Parquet** y se carga al contenedor **PROCESADOS**.

---

### 🖋️ Renombre de columnas

| Nombre original      | Nombre estándar | Tipo de dato |
|----------------------|----------------|--------------|
| Markets              | mkt_tag        | string |
| Periods              | period         | datetime (ISO string) |
| TIPO DE JUGO DC      | segment        | string |
| FABRICANTES RD       | producer       | string |
| MARCAS RD            | brand          | string |
| EMPAQUES             | container      | string |
| CONTENIDO            | size           | string |
| SABORES RD           | flavor         | string |
| (Columnas dinámicas de KPIs) | kpi | string |
| (Valores de KPIs) | value | numeric |

---

### 📄 Comentarios

- El proceso detecta automáticamente el header sin depender de una fila fija.
- La estructura final se normaliza en formato largo (modelo analítico orientado a KPIs).
- Se implementa jerarquía de atributos comerciales para análisis multinivel.
- El archivo final se guarda con nomenclatura: `nielsen_rd_{file_code}.parquet`.