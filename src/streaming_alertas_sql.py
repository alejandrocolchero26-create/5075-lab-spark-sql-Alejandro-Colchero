from pyspark.sql import  SparkSession

spark = SparkSession.builder \
    .appName("Lab-Spark-SQL") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# Lectura continua desde Kafka y registro de vista temporal kafka_raw
df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "telemetria-sensores") \
    .option("startingOffsets", "earliest") \
    .load()

df_kafka.createOrReplaceTempView("kafka_raw")

# Lógica de negocio delegada íntegramente a spark.sql
df_alertas = spark.sql("""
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
""")

# Persistencia en modo append, Parquet, checkpointLocation y trigger de 10s
query = df_alertas.writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", "hdfs://namenode:9000/datos/alertas_termicas/") \
    .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/alertas_termicas/") \
    .trigger(processingTime="10 seconds") \
    .start()

query.awaitTermination()
