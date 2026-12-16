# Pipeline Unificado de Datos con Spark SQL (ETL Batch en HDFS y Alertas en Streaming desde Apache Kafka)

- **Autor:** Alejandro Colchero Alcaraz
- **Módulo** Big Data Aplicado - Laboratorio AEE

Implementación de una arquitectura unificada de procesamiento de datos sobre **Apache Spark 3.5.3**, **HDFS** y **Apache Kafka (modo KRaft)** para una operadora logística farmacéutica especializada en cadena de frío. Mediante un único motor distribuido y un mismo lenguaje declarativo (**Spark SQL**).

## Estructura del Repositorio

```text
5075-lab-spark-sql-Alejandro-Colchero/
├── .gitignore                      # Exclusión de logs, metadatos, metastore_db/, spark-warehouse/ y caché
├── README.md                       # Guía reproducible de despliegue, comandos y conclusiones técnicas
├── REFUERZO.md                     # Misión de refuerzo: cuarentena, stream-static y optimización de joins
├── sql/
│   ├── etl_logistica.sql           # Pipeline Batch 100 % Spark SQL (Fase 1)
│   └── auditoria_calidad.sql       # Cuarentena y KPI de integridad (refuerzo)
├── src/
│   ├── streaming_alertas_sql.py    # Pipeline Streaming híbrido Kafka + spark.sql() (Fase 2)
│   └── streaming_enriquecido_sql.py # Streaming con LEFT JOIN al catálogo de rutas (refuerzo)
└── docs/
    ├── img/                        # Capturas de REFUERZO.md
    └── informe_evidencias.pdf      # Informe técnico con evidencias auditadas (E1 - E5) y referencias IEEE
```

## Requisitos Previos
- **Docker** y **Docker Compose** instalados y operativos.
- Clúster local contenedorizado con los servicios `namenode`, `datanode`, `kafka` (modo KRaft), `spark-master` y `spark-worker`.
- Ficheros `docker-compose.yml`, `hadoop.env` y `telemetria_envios.csv` del laboratorio, copiados en la raíz del proyecto. No se incluyen en el repositorio.
- El servicio `spark-master` debe publicar el puerto `4040` para poder abrir la Spark Web UI.

## Guía de Despliegue y Ejecución Paso a Paso

### Fase 0: Preparación del entorno e ingesta inicial en HDFS

1. **Levantamos la infraestructura con Docker Compose:**
   ```bash
   docker compose up -d
   docker ps
   ```

2. **Creamos la estructura de directorios en HDFS (capas Bronce, Plata/Oro, Alertas y Checkpoints):**
    ```bash
    docker exec -it namenode hdfs dfs -mkdir -p /datos/raw
    docker exec -it namenode hdfs dfs -mkdir -p /datos/curated
    docker exec -it namenode hdfs dfs -mkdir -p /datos/alertas_termicas
    docker exec -it namenode hdfs dfs -mkdir -p /checkpoints/alertas_termicas
    ``` 

3. **Subimos el dataset a HDFS, lo copiamos en ('datos/raw/'):**
    ```bash
    docker cp telemetria_envios.csv namenode:/tmp/telemetria_envios.csv
    docker exec -it namenode hdfs dfs -put -f /tmp/telemetria_envios.csv /datos/raw/
    docker exec -it namenode hdfs dfs -ls /datos/raw/
    ```

4. **Copiamos los scripts al contenedor de Spark** (hay que repetirlo si se modifican):
    ```bash
    docker cp sql spark-master:/opt/spark/work-dir/
    docker cp src spark-master:/opt/spark/work-dir/
    ```

### Fase 1: Pipeline Batch 100 % Spark SQL

**Una vez tenemos creado nuestro script en SQL hacemos lo siguiente:**

1. **Ejecutamos el script Batch en `spark-sql`:**
   ```bash
   docker exec -i spark-master /opt/spark/bin/spark-sql --master "local[*]" -f sql/etl_logistica.sql
   ```

2. **Verificamos el particionado y los ficheros `.parquet` en HDFS:**
   ```bash
   docker exec -it namenode hdfs dfs -ls -R /datos/curated/resumen_rutas/
   ```

### Fase 2: Streaming desde Kafka con el Patrón Híbrido `spark.sql()`

Nuestro script `streaming_alertas_sql.py` configura la lectura continua desde Kafka (`spark.readStream`), registra la vista temporal `kafka_raw` y delega íntegramente a `spark.sql()` el parseo JSON (`from_json`) y el filtrado de incidencias críticas (`temperatura_c > 8.0`), persistiendo en Parquet sobre HDFS con micro-lotes de 10 segundos y checkpointing.

1. **Creamos el **Topic** `telemetria-sensores` en Apache Kafka:**
   ```bash
   docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
     --create \
     --topic telemetria-sensores \
     --bootstrap-server localhost:9092 \
     --partitions 1 \
     --replication-factor 1
   ```

2. **Lanzamos el pipeline de Structured Streaming en (Terminal 1):**
   ```bash
   docker exec -it spark-master /opt/spark/bin/spark-submit \
     --master "local[*]" \
     --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
     src/streaming_alertas_sql.py
   ```
   *(Con el streaming activo, la Spark Web UI está accesible en `http://localhost:4040`).*

3. **Insertamos los mensajes JSON de prueba desde el productor de consola de Kafka (Terminal 2):**
   ```bash
   docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh \
     --topic telemetria-sensores \
     --bootstrap-server localhost:9092
   ```
   Introducimos al menos 6 eventos combinando temperaturas normales ($\le 8,0\text{ }^\circ\text{C}$) y alertas críticas ($> 8,0\text{ }^\circ\text{C}$):
   ```json
   {"id_envio": "ENV-01", "id_ruta": "R-01", "temperatura_c": 4.2, "marca_tiempo": "2026-12-01 10:00:00"}
   {"id_envio": "ENV-02", "id_ruta": "R-01", "temperatura_c": 9.5, "marca_tiempo": "2026-12-01 10:01:00"}
   {"id_envio": "ENV-03", "id_ruta": "R-02", "temperatura_c": 5.8, "marca_tiempo": "2026-12-01 10:02:00"}
   {"id_envio": "ENV-04", "id_ruta": "R-02", "temperatura_c": 11.3, "marca_tiempo": "2026-12-01 10:03:00"}
   {"id_envio": "ENV-05", "id_ruta": "R-03", "temperatura_c": 7.9, "marca_tiempo": "2026-12-01 10:04:00"}
   {"id_envio": "ENV-06", "id_ruta": "R-03", "temperatura_c": 8.6, "marca_tiempo": "2026-12-01 10:05:00"}
   ```
   *Resultado verificado:* Solo las 3 alertas críticas (`ENV-02`, `ENV-04`, `ENV-06`) se materializan en `/datos/alertas_termicas/`.

4. **Hacemos una prueba de resiliencia y recuperación ante fallos:**

    Detenemos el streaming con `Ctrl+C` en la Terminal 1, enviamos estas 2 alertas desde el productor (Terminal 2) y volvemos a lanzar el mismo `spark-submit` del paso 2:
    ```json
    {"id_envio": "ENV-07", "id_ruta": "R-01", "temperatura_c": 12.4, "marca_tiempo": "2026-12-01 10:10:00"}
    {"id_envio": "ENV-08", "id_ruta": "R-04", "temperatura_c": 9.9, "marca_tiempo": "2026-12-01 10:11:00"}
    ```
    ```bash
    docker exec -it namenode hdfs dfs -ls /datos/alertas_termicas/ /checkpoints/alertas_termicas/offsets/
    echo "SELECT * FROM parquet.\`hdfs://namenode:9000/datos/alertas_termicas/\` ORDER BY id_envio;" | docker exec -i spark-master /opt/spark/bin/spark-sql
    ```
    *Resultado verificado:* Se registran los ficheros de control `offsets/0` y `offsets/1` en `/checkpoints/alertas_termicas/offsets/`, se generan dos ficheros `.snappy.parquet` independientes en modo `append` y la consulta final devuelve exactamente **5 alertas** (`ENV-02`, `ENV-04`, `ENV-06`, `ENV-07`, `ENV-08`).

### Fase 3: Auditoría de Ejecución en la Spark Web UI

Al inspeccionar **Stages $\rightarrow$ Details for Stage 0** en la Spark Web UI (`http://localhost:4040`):

* **DAG Visualization:** Todo el micro-lote (`MicroBatchScan` $\rightarrow$ `Filter` $\rightarrow$ `Project` $\rightarrow$ `WholeStageCodegen (1)`) se ejecuta íntegramente dentro de un único **Stage 0** sin operadores `Exchange` ni *shuffle* entre etapas.
* **Event Timeline y Summary Metrics:** La tarea (`1/1` completada) finaliza en **1 s**, concentrando el tiempo de ejecución en CPU (**Executor Computing Time**), con un tiempo mínimo de recolección de basura (**GC Time: 26.0 ms**), **0 B** en *Shuffle Read / Write* y **1.2 KiB / 2** registros escritos directamente en HDFS (*Output Size / Records*).

Con esto damos por finalizado el laboratorio.

## Informacion consultada

Toda esta informacion la hemos consultado de las paginas proporcionadas por el profesor en los apuntes y/o en las instrucciones del laboratorio.

- Apache Software Foundation, Web UI - Spark 4.3.0 Documentation, Apache Spark. [En
línea]. Disponible en: https://spark.apache.org/docs/latest/web-ui.html. [Accedido:
03-dic-2026]
- Apache Software Foundation, Structured Streaming Programming Guide - Spark 4.3.0
Documentation, Apache Spark. [En línea]. Disponible en:
https://spark.apache.org/docs/latest/streaming/index.html. [Accedido: 03-dic-2026].
- Apache Software Foundation, Spark SQL and DataFrames - Spark 4.3.0
Documentation, Apache Spark. [En línea]. Disponible en:
https://spark.apache.org/docs/latest/sql-programming-guide.html. [Accedido:
03-dic-2026].