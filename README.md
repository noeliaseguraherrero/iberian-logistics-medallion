# Iberian Cloud Logistics

Proyecto final de la asignatura de Big Data. Noelia Segura Herrero.

En este proyecto he montado un pipeline de datos con arquitectura Medallion (Bronze, Silver y Gold) en Microsoft Fabric, partiendo de dos ficheros JSON con datos sucios y terminando en unas tablas listas para analizar y llevar a Power BI.

## El caso

Iberian Cloud Logistics es una empresa ficticia de distribución que trabaja en la península ibérica. Sus sistemas exportan dos ficheros:

- `raw_customers`: 167 clientes.
- `raw_orders_shipments`: 853 pedidos con sus envíos (producto, cantidades, precios, transportista y plazos de entrega).

Los datos tienen bastantes errores: duplicados, nulos, edades imposibles como -10 o 999, emails sin `@`, cantidades y precios negativos, pedidos de clientes que no existen y entregas sin la fecha real informada. El objetivo es limpiarlos y modelarlos para analizar las ventas, el cumplimiento de plazos de los transportistas y el valor de cada cliente (segmentación RFM).

## Arquitectura

He usado un lenguaje distinto en cada capa, según lo que mejor encaja con cada parte del trabajo:

| Capa | Lenguaje | Qué hace | Tablas |
|---|---|---|---|
| Bronze | PySpark | Carga los JSON tal cual, añadiendo la fecha de ingesta y el fichero de origen | `bronze_customers`, `bronze_orders_shipments` |
| Auditoría | PySpark | Mide los problemas de calidad del origen | `dq_bronze_audit` |
| Silver | Scala (`Dataset[T]`) | Aplica las reglas de negocio: valida, normaliza, elimina duplicados y descarta pedidos sin cliente válido | `silver_customers`, `silver_orders_shipments` |
| Gold | PySpark | Crea los datamarts para negocio | `gold_dm_sales_performance`, `gold_dm_logistics_sla`, `gold_dm_customer_360_rfm` |
| Consumo | Spark SQL | Responde a las preguntas de negocio y optimiza las tablas Gold con `OPTIMIZE ... ZORDER BY` | - |

Todas las tablas son Delta y están guardadas en el esquema `dbo` del Lakehouse.

## Entorno en Fabric

- Workspace: `iberian-logistics-medallion`.
- Lakehouse: `iberian_logistics_lh`, con los JSON en `Files/landing_json` y las tablas en `Tables/dbo`.
- Entorno: `iberian_env_runtime13` (Runtime 1.3, con Spark 3.5 y Delta 3.2). La sesión usa 1 driver y 2 executors de 4 cores, así que `sc.defaultParallelism` da 8.

Para ejecutarlo basta con importar el notebook en el workspace, adjuntar el Lakehouse y el entorno, y ejecutar todas las celdas en orden.

## Dashboard de Power BI

He conectado Power BI al Lakehouse con un modelo semántico en modo Direct Lake (`iberian_logistics_model`) que carga las tres tablas Gold y la tabla de auditoría, con las medidas en DAX. El informe `Iberian_Cloud_Logistics_Dashboard` tiene cuatro páginas:

- Comercial / Ventas: facturación, pedidos y ticket medio por mes, ciudad, segmento y categoría, con el Top 5 de ciudad y categoría.
- Operaciones / SLA Logístico: entregas a tiempo, retrasos y coste por transportista y ciudad, con un semáforo sobre el objetivo del 65 %.
- Fidelización / RFM: valor de los clientes (LTV), frecuencia y recencia por segmento RFM.
- Calidad del dato: reglas de calidad de Bronze y registros descartados al pasar a Silver.

El fichero `.pbix` está en `powerbi/` y las capturas de cada página en `evidence/powerbi/`.

## Producción y datos en tiempo real

También he llevado el proyecto a producción con datos en streaming. Un generador simula la web y envía pedidos a un Eventstream; desde ahí llegan a un Eventhouse y a Bronze, y un notebook con Structured Streaming los pasa a Silver y Gold con las mismas reglas que el batch. Un panel en tiempo real muestra los pedidos al momento, una canalización lo ejecuta todo cada día a las 07:00 y la app de Fabric `Iberian Cloud Logistics`, publicada desde el workspace de producción, junta el informe y el panel.

App de Fabric: [Iberian Cloud Logistics](https://app.fabric.microsoft.com/groups/0c9695cd-a201-4399-883a-9ef19ab95dda/orgapps/3b805bf6-19af-4b87-ae2e-a8e9b71273b5) (hace falta acceso al workspace). El código está en `streaming/` y las capturas en `evidence/produccion-streaming/`.

## Estructura del repositorio

```text
iberian-logistics-medallion/
├── notebook/        Notebook del proyecto ya ejecutado en Fabric
├── evidence/
│   ├── fabric/      Capturas de la ejecución (Spark UI, auditoría, Silver, Gold, consultas SQL y Lakehouse)
│   ├── powerbi/     Capturas del dashboard
│   └── produccion-streaming/  Capturas del streaming, la producción y la app
├── streaming/       Generador, Structured Streaming y consultas del panel en tiempo real
├── powerbi/         Dashboard de Power BI
├── report/          Informe ejecutivo
└── docs/
    └── enunciado/   Enunciado de la práctica
```

## Resultados principales

- Después de la limpieza quedan 134 de los 167 clientes y 609 de los 853 pedidos. Es decir, se descarta un 19,76 % de los clientes y un 28,6 % de los pedidos por problemas de calidad.
- Las tablas Gold tienen 361 filas (ventas), 110 (SLA logístico) y 129 (clientes con su segmento RFM).
- El transportista con peor cumplimiento de plazos es TransNorte, con un 57,32 % de entregas a tiempo y 1,05 días de retraso medio.
- En la segmentación RFM salen 17 clientes Champion, 36 Loyal High-Value, 35 At Risk / Churn y 41 Regular.
