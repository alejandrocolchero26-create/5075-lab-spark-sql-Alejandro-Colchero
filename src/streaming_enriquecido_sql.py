from pyspark.sql import SparkSession

spark = SparkSession.builder.appName(
    "Lab-Spark-Streaming-Enriquecido-SQL"
).getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# 1. Carga estática de la tabla curada en Parquet y registro como vista temporal
df_catalogo = spark.read.parquet("hdfs://namenode:9000/datos/curated/resumen_rutas/")
df_catalogo.createOrReplaceTempView("catalogo_rutas")

# 2. Lectura continua desde Kafka y registro como vista temporal kafka_raw
df_kafka = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "telemetria-sensores")
    .option("startingOffsets", "earliest")
    .load()
)

df_kafka.createOrReplaceTempView("kafka_raw")

# 3. Parseo JSON, filtrado (> 8.0), LEFT JOIN y cálculo de métricas en spark.sql
df_enriquecido = spark.sql("""
    WITH alertas AS (
        SELECT
            datos.id_envio,
            datos.id_ruta,
            datos.temperatura_c,
            datos.marca_tiempo
        FROM (
            SELECT from_json(
                CAST(value AS STRING),
                'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP'
            ) AS datos
            FROM kafka_raw
        )
        WHERE datos.temperatura_c > 8.0
    )
    SELECT
        a.id_envio,
        a.id_ruta,
        c.zona,
        a.temperatura_c,
        c.temp_media_c,
        ROUND(a.temperatura_c - c.temp_media_c, 2) AS desviacion_c,
        CASE
            WHEN a.temperatura_c >= 12.0 THEN 'CRITICA'
            ELSE 'ALTA'
        END AS nivel_alerta,
        a.marca_tiempo
    FROM alertas a
    LEFT JOIN catalogo_rutas c
        ON a.id_ruta = c.id_ruta
""")

# 4. Persistencia en modo append en HDFS con checkpointLocation
query = (
    df_enriquecido.writeStream.outputMode("append")
    .format("parquet")
    .option("path", "hdfs://namenode:9000/datos/alertas_enriquecidas/")
    .option(
        "checkpointLocation", "hdfs://namenode:9000/checkpoints/alertas_enriquecidas/"
    )
    .trigger(processingTime="10 seconds")
    .start()
)

# 5. Auditoría Catalyst (Bloque 3): en un DataFrame de streaming, df.explain(True) solo
#    resuelve los planes lógicos; el plan físico requiere una StreamingQuery activa.
#    Se procesa el primer micro-lote y se imprime el plan de ejecución real.
query.processAllAvailable()
query.explain(True)

query.awaitTermination()
