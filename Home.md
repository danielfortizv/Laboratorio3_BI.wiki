# Laboratorio 3 - Desarrollo de ETLs en AWS

## Integrantes del grupo
- Brayan Estiven Salcedo Suarez 202022731
- Julian David Parra Forrero 202013033
- Daniel Felipe Ortiz Vallejo 202221234

## Tabla de Contenido
1. [Introducción](#introducción)
2. [Arquitectura de la solución](#arquitectura-de-la-solución)
3. [Etapa 1: Activación de servicios](#etapa-1-activación-de-servicios)
4. [Etapa 2: Proceso ETL](#etapa-2-proceso-etl)
5. [Etapa 3: Modelo multidimensional y análisis](#etapa-3-modelo-multidimensional-y-análisis)
6. [Preguntas y respuestas](#preguntas-y-respuestas)
7. [Conclusiones](#conclusiones)

## Introducción

Este laboratorio tiene como objetivo principal entender los fundamentos y componentes básicos de un proceso ETL, implementando un ejercicio práctico utilizando los servicios en la nube de AWS. Durante el desarrollo de este laboratorio, nos familiarizamos con herramientas como S3, Glue y Redshift, las cuales son fundamentales para la implementación de procesos ETL en entornos empresariales.

El caso de estudio se basa en una empresa distribuidora llamada WWI (Wide World Importers), que requiere un proceso ETL para extraer información transaccional que posteriormente será cargada en un modelo multidimensional para su análisis.

## Arquitectura de la solución

La arquitectura implementada para este laboratorio consiste en tres componentes principales de AWS:

1. **AWS S3 (Simple Storage Service)**: Se utiliza como repositorio de datos origen, donde se almacenan los archivos CSV con la información transaccional de WWI.

2. **AWS Glue**: Servicio de integración de datos que permite crear, ejecutar y monitorear flujos de trabajo ETL. En nuestro caso, se utilizó para transformar los datos de formato CSV a un esquema multidimensional.

3. **AWS Redshift**: Servicio de almacenamiento de datos que funcionó como nuestro data warehouse, donde se cargaron las tablas dimensionales y de hechos resultantes del proceso ETL.

La siguiente imagen muestra el flujo de datos implementado:

![image](https://github.com/user-attachments/assets/f8ed2c6f-1053-4f2e-ad06-7ae014c7d9b6)

## Etapa 1: Activación de servicios

Para comenzar el laboratorio, descargamos los datos desde el enlace proporcionado en el enunciado y seguimos los pasos de configuración inicial:

1. Accedimos a nuestra cuenta AWS Academy mediante las credenciales proporcionadas.
2. Verificamos que los archivos CSV estuvieran correctamente cargados en el bucket S3 `uniandes-bi-lab3-202510-source`.
3. Confirmamos que los siguientes archivos estaban disponibles:
   - data_StockItems.csv
   - data_Orders.csv
   - data_OrderLines.csv
   - data_PackageTypes.csv

## Etapa 2: Proceso ETL

### Diseño del ETL base

Iniciamos con el ETL base proporcionado por el instructor. Este ETL estaba diseñado para:
- Extraer datos de StockItems, Orders y OrderLines desde S3
- Transformar los datos mediante filtrado de columnas, generación de claves primarias con UUIDs, y unión de tablas
- Cargar los datos en el modelo dimensional en Redshift

A continuación, se muestra la visualización del flujo ETL en AWS Glue:


### Extensión del ETL

Para cumplir con los requisitos del laboratorio, extendimos el ETL base para incluir una nueva dimensión llamada `PackageTypes`. Los pasos realizados fueron:

1. Agregamos un nuevo nodo de origen para extraer datos del archivo `data_PackageTypes.csv`.
2. Creamos un nodo de transformación para mapear y limpiar los campos necesarios.
3. Configuramos un nodo de destino para cargar los datos en la tabla `dim_packagetypes` en Redshift.
4. Adicionalmente, modificamos el flujo ETL para agregar una medida derivada `TotalPrice` calculada como `Quantity * UnitPrice` en la tabla de hechos.

El código que implementa esta modificación se puede ver en el siguiente fragmento del script de AWS Glue:

```python
# Script para agregar TotalPrice a OrderLines
OrderLines_df = FilterOrderLinesColumns_node1682645044112.toDF()
OrderLines_df = OrderLines_df.withColumn(
    "totalprice", SqlFuncs.col("quantity") * SqlFuncs.col("unitprice")
)
FilterOrderLinesColumns_node1682645044112 = DynamicFrame.fromDF(
    OrderLines_df, glueContext, "FilterOrderLinesColumns_node1682645044112"
)

# Script para crear la tabla dim_packagetypes en Redshift
Load_PackageTypes_to_Redshift_node1746206702916 = glueContext.write_dynamic_frame.from_options(
    frame=ChangeSchema_node1746203857007, 
    connection_type="redshift", 
    connection_options={
        "redshiftTmpDir": "s3://aws-glue-assets-329113169673-us-east-1/temporary/", 
        "useConnectionProperties": "true", 
        "dbtable": "public.dim_packagetypes", 
        "connectionName": "Redshift connection", 
        "preactions": "DROP TABLE IF EXISTS public.dim_packagetypes; CREATE TABLE IF NOT EXISTS public.dim_packagetypes (packagetypeid VARCHAR, packagetypename VARCHAR, lasteditedby VARCHAR, validfrom VARCHAR, validto VARCHAR);"
    }, 
    transformation_ctx="Load_PackageTypes_to_Redshift_node1746206702916"
)
```

El diagrama final del ETL extendido se muestra a continuación:



## Etapa 3: Modelo multidimensional y análisis

### Modelo Multidimensional

Después de la ejecución exitosa del ETL, se creó el siguiente modelo multidimensional en Redshift:

![diagrama_multidimensionalLAB](https://github.com/user-attachments/assets/e410f87f-1c58-419d-a074-bbd813f4711a)

Este modelo consta de:

- **Tablas dimensionales**:
  - `dim_stockitems`: Contiene información sobre los productos (artículos).
  - `dim_orderdates`: Almacena las fechas de las órdenes.
  - `dim_packagetypes`: Nueva dimensión que incluye los tipos de paquetes utilizados.

- **Tabla de hechos**:
  - `fact_orders`: Contiene las medidas (quantity, unitprice, taxrate, totalprice) y las claves foráneas a las dimensiones.

### Consultas SQL

Para analizar la información cargada en nuestro modelo multidimensional, diseñamos e implementamos las siguientes consultas SQL:

**Consulta 1: Top 10 productos con mayor venta total**
```sql
SELECT stockitemname, SUM(totalprice) AS total_ventas
FROM fact_orders
GROUP BY stockitemname
ORDER BY total_ventas DESC
LIMIT 10;
```

Resultado:
![WhatsApp Image 2025-05-03 at 15 35 57_d206cff3](https://github.com/user-attachments/assets/77c332f1-34f8-4241-acd6-8b9b925e2675)


**Consulta 2: Ventas diarias**
```sql
SELECT d.orderdate, SUM(o.totalprice) AS ventas_diarias
FROM fact_orders o
JOIN dim_orderdates d
ON o.orderdateuuid = d.orderdateuuid
GROUP BY d.orderdate
ORDER BY d.orderdate
LIMIT 10;
```

Resultado:
![WhatsApp Image 2025-05-03 at 15 35 00_0f13a73c](https://github.com/user-attachments/assets/cc512c42-c914-4229-a14e-a2aab3f99345)


**Consulta 3: Verificación del cálculo de TotalPrice**
```sql
SELECT quantity, unitprice, totalprice,
       quantity * unitprice AS calculo_manual
FROM fact_orders
LIMIT 10;
```

Resultado:
![WhatsApp Image 2025-05-03 at 17 18 02_a84b8a98](https://github.com/user-attachments/assets/745f704a-932f-46c9-8525-1f026e84a784)


## Preguntas y respuestas

### ¿Qué ventajas y desventajas observa al momento de implementar un ETL utilizando este tipo de herramientas respecto a desarrollarlo utilizando Python, Pandas y demás herramientas vistas durante la primera parte del curso?

**Ventajas:**
- Escalabilidad: AWS Glue está diseñado para manejar grandes volúmenes de datos de manera eficiente.
- Serverless: No es necesario aprovisionar infraestructura, AWS se encarga de ello.
- Integración nativa: Los servicios AWS (S3, Glue, Redshift) están integrados, facilitando la configuración y el flujo de datos.
- Interfaz visual: La interfaz de arrastrar y soltar de AWS Glue Studio facilita la creación y comprensión del flujo de trabajo.
- Monitorización: AWS proporciona herramientas integradas para monitorizar y depurar los trabajos ETL.

**Desventajas:**
- Curva de aprendizaje: Requiere familiarizarse con la interfaz y servicios específicos de AWS.
- Menor flexibilidad: Comparado con código personalizado en Python/Pandas, hay ciertas limitaciones en las transformaciones predefinidas.
- Costo: Los servicios de AWS tienen un costo asociado que puede ser significativo dependiendo del volumen de datos.
- Dependencia del proveedor: Al utilizar servicios específicos de AWS, se crea una dependencia con este proveedor.
- Depuración más compleja: Identificar errores puede ser más difícil que en un entorno local con Python/Pandas.

### A partir del resto de información contenida en los archivos CSV proporcionados, ¿qué otros análisis considera que se pueden soportar y cómo se traducirían a dimensiones y medidas sobre el modelo actual?

Con la información contenida en los archivos CSV, podríamos implementar los siguientes análisis adicionales:

1. **Análisis de Ventas por Cliente**: 
   - Nueva dimensión: `dim_customers` (desde Orders.customerid)
   - Medidas: ventas totales, frecuencia de compra, valor promedio de pedido

2. **Análisis de Desempeño de Vendedores**:
   - Nueva dimensión: `dim_salespersons` (desde Orders.salespersonpersonid)
   - Medidas: ventas totales, número de pedidos, comisiones

3. **Análisis de Categorías de Productos**:
   - Extender `dim_stockitems` con información adicional como categorías y marcas
   - Medidas: ventas por categoría, márgenes de ganancia por categoría

4. **Análisis Geográfico**:
   - Nueva dimensión: `dim_geography` (basada en la ubicación del cliente)
   - Medidas: ventas por región, densidad de clientes

5. **Análisis de Estacionalidad**:
   - Extender `dim_orderdates` con atributos como día de la semana, mes, trimestre, año
   - Medidas: tendencias de ventas, patrones estacionales

### ¿Qué errores se le presentaron en el desarrollo del laboratorio y qué solución plantearon? Haga énfasis en los que fueron más difíciles de solucionar.

La parte que más errores se presentaron fue modificando el ETL debido a que al principio no se sabía cómo conectar los nodos, ni qué nodos utilizar para el desarrollo del laboratorio. Además, se optó por hacer modificaciones por el script y no se sabía que al modificar el script AWS no deja volver a la vista de diagramas, por lo que no se pudo comprobar visualmente la realización de añadir una columna en OrderLines llamada TotalPrice = Quantity * UnitPrice. Sin embargo, se realizó una búsqueda por redshift y se evidenció que está bien modificado.

Otros errores comunes que enfrentamos:

1. **Problemas de permisos en Redshift**: Inicialmente tuvimos errores de acceso al intentar conectar Glue con Redshift. La solución fue verificar y ajustar los permisos IAM asociados a la conexión.

2. **Tipos de datos incompatibles**: Al cargar los datos en Redshift, encontramos errores por incompatibilidad de tipos entre las columnas de los archivos CSV y las definiciones en Redshift. Fue necesario ajustar las transformaciones de mapeo para garantizar compatibilidad.

3. **Duplicación de datos**: Al ejecutar el ETL varias veces sin limpiar las tablas, encontramos duplicación de datos. Implementamos la opción "drop" en las configuraciones de carga para evitar este problema.

4. **Errores en las conexiones de los nodos**: Al diseñar el flujo para incluir la nueva dimensión PackageTypes, tuvimos dificultades para establecer las conexiones correctas entre nodos. Fue necesario entender mejor cómo funcionan las transformaciones y uniones en Glue.

## Conclusiones

- AWS proporciona un ecosistema integral de herramientas para implementar procesos ETL a escala empresarial.
- El uso de servicios gestionados como Glue y Redshift permite reducir la complejidad operativa, aunque requiere adaptarse a su forma de trabajo.
- El modelo multidimensional implementado proporciona una base sólida para el análisis de datos de ventas de WWI.
- La extensión del ETL para incluir nuevas dimensiones y medidas fue un ejercicio valioso para entender la flexibilidad y limitaciones de AWS Glue.
- Las consultas SQL en Redshift demostraron el potencial analítico del modelo multidimensional implementado.
