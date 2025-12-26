# Documentación Técnica - Limpieza
## Fuente: Listado Fuentes Oficiales

### 🔎 Origen de datos

|                |                                    |
|----------------|------------------------------------|
| Fuente         | ListadoFuentesOficialesBeliv2025.xlsx           |
| Tipo de origen | Excel                              |
| Referencia     | [ListadoFuentesOficialesBeliv2025.xlsx](https://mariposacbc.sharepoint.com/:x:/r/sites/BelivData/Shared%20Documents/DATA/DATA/Fuentes%20de%20Datos/FuentesDisponiblesOficiales/ListadoFuentesOficialesBeliv2025.xlsx?d=w2451ba51c4a642119c5dc68b8b72bbed&csf=1&web=1&e=WM5CYv)                          |
| Extracción     | Sí                                 |
| Formato        | xlsx                               |
| Periodicidad   | Mensual                             |
| Flujo          | [Utilities_DataSources](https://adb-2702793180102599.19.azuredatabricks.net/jobs/50304226580365?o=2702793180102599)         |


### 📔 Lectura de origen

|                        |                            |
|------------------------|----------------------------|
| Herramienta utilizada  | Logic App                 |
| Horario de extracción  | 5:00 P.M.                  |
| Periodicidad           | Mensual                     |
| Contenedor             | zona-crudos                |
| Dirección              | creado_interno/fuentes_oficiales/{date}  |


### 🫧 Limpieza de la data

|                            |                             |
|----------------------------|-----------------------------|
| Lenguaje de programación   |  Python                     |
| Horario de limpieza        |  5:50 P.M.                  |
| Periodicidad               |  Mensual                    |
| Formato de almacenamiento  |  Parquet                    |
| Contenedor                 |  zona-procesados            |
| Dirección                  |  creado_interno/fuentes_oficiales/{date}  |

#### Descripción

1. Se realiza la instalación de librerías como `pandas` y `azure-blob-storage`.
2. Se obtiene la data cruda de zona de crudos en el path `creado_interno/fuentes_oficiales`.
3. Después se realiza el proceso de renombrar las columnas que vienen en el archivo crudo dado un mapeo detallado en la parte de abajo.
4. Al terminar esta limpieza y renombrado de columnas, los archivos limpios se escriben en zona de procesaos, en el mismo path de zona de crudos.


### 🖋️ Renombre de columnas

| Nombre original        | Nombre estándar       | Tipo de dato |
|------------------------|------------------------|--------------|
| DataArea               | data_area              | str          |
| Area                   | area                   | str          |
| Fuente Funcional       | functional_source      | str          |
| Fuente Cruda           | raw_source             | str          |
| TAB Cruda              | raw_tab                | str          |
| Fuente transformación  | transformation_source  | str          |
| Flag fuente bruta      | raw_source_flag        | str          |
| Activa Beliv           | active_beliv           | str          |
| Inactiva               | inactive               | str          |
| Dependecia flujo Apex  | apex_flow_dependency   | str          |
| Obsoleta               | obsolete               | str          |
| Tipo de Fuente         | source_type            | str          |
| Governance Quality     | governance_quality     | str          |
| Contacto Tecnico       | technical_contact      | str          |
| Contacto Funcional     | functional_contact     | str          |
| Comment                | comment                | str          |
| URL FLUJO              | url_flow               | str          |
| RecomendacionTecnica   | recommendation         | str          |
| Dashboard/Modelo       | dashboard_or_model     | str          |


