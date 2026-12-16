# Misión de Refuerzo — Cuarentena, Stream-Static y optimización de Joins en Spark SQL

### Pareja de Pair Programming:
- Alejandro Colchero Alcaraz
- Antonio Luis Vela García
- **Módulo:** 5075 Big Data Aplicado (IABD) · **Rama:** `refuerzo-spark-sql`

## E1 — Cuarentena y KPI de integridad

Preparación y ejecución de [`sql/auditoria_calidad.sql`](sql/auditoria_calidad.sql):

```bash
docker exec -it namenode hdfs dfs -mkdir -p /datos/cuarentena/batch_rechazados
docker exec -i spark-master /opt/spark/bin/spark-sql --master "local[*]" \
  --conf spark.hadoop.hive.cli.print.header=true -f sql/auditoria_calidad.sql
docker exec -it namenode hdfs dfs -ls /datos/cuarentena/batch_rechazados/
```

Los registros con `temperatura_c IS NULL OR retraso_min < 0` se guardan en Parquet con la columna
`motivo_rechazo` (`TEMP_NULA`, `RETRASO_NEGATIVO` o `MULTIPLE`). No se descartan sin dejar rastro, así que se pueden auditar después.

![Script y listado HDFS de la cuarentena](/docs/img/E1.png)

| total_registros_leidos | registros_validos | registros_cuarentena | porcentaje_integridad |
|---|---|---|---|
| 500 | 450 | 50 | **90.00 %** |

![KPI de integridad](/docs/img/resultado.png)

## E2 — Enriquecimiento Stream-Static

```bash
docker exec -it namenode hdfs dfs -mkdir -p /datos/alertas_enriquecidas /checkpoints/alertas_enriquecidas
docker exec -it spark-master /opt/spark/bin/spark-submit --master "local[*]" \
  --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 src/streaming_enriquecido_sql.py
```

[`src/streaming_enriquecido_sql.py`](src/streaming_enriquecido_sql.py) registra el Parquet `resumen_rutas` como la vista estática
`catalogo_rutas` y el topic de Kafka como `kafka_raw`. Todo lo demás lo resuelve un único `spark.sql()`: `from_json`, el filtro `> 8.0`,
el `LEFT JOIN` por `id_ruta`, `desviacion_c` y `nivel_alerta`.

![Script Python](/docs/img/E2.png)

Eventos de prueba enviados con `kafka-console-producer.sh`:

```json
{"id_envio": "REF-01", "id_ruta": "RUTA-N01", "temperatura_c": 5.1,  "marca_tiempo": "2026-12-10 10:00:00"}
{"id_envio": "REF-02", "id_ruta": "RUTA-C02", "temperatura_c": 9.3,  "marca_tiempo": "2026-12-10 10:01:00"}
{"id_envio": "REF-03", "id_ruta": "RUTA-O02", "temperatura_c": 12.7, "marca_tiempo": "2026-12-10 10:02:00"}
{"id_envio": "REF-04", "id_ruta": "RUTA-S01", "temperatura_c": 10.4, "marca_tiempo": "2026-12-10 10:03:00"}
{"id_envio": "REF-05", "id_ruta": "RUTA-X99", "temperatura_c": 13.2, "marca_tiempo": "2026-12-10 10:04:00"}
```

`REF-01` se filtra porque no supera 8 °C. `REF-03` y `REF-05` son `CRITICA` (≥ 12 °C). `RUTA-X99` no está en el catálogo:
con el `LEFT JOIN` la alerta se conserva con `zona` y `desviacion_c` a `NULL`, mientras que un `INNER JOIN` la habría perdido.

```bash
echo "SELECT id_envio, id_ruta, zona, temperatura_c, desviacion_c, nivel_alerta FROM parquet.\`hdfs://namenode:9000/datos/alertas_enriquecidas/\` ORDER BY id_envio;" \
  | docker exec -i spark-master /opt/spark/bin/spark-sql
```

Resultado obtenido (`hdfs dfs -ls` muestra `_spark_metadata/` y un `part-00000-….snappy.parquet` de 2451 B):

```text
id_envio  id_ruta   zona    temperatura_c  desviacion_c  nivel_alerta
REF-02    RUTA-C02  Centro  9.3            4.0           ALTA
REF-03    RUTA-O02  Oeste   12.7           6.32          CRITICA
REF-04    RUTA-S01  Sur     10.4           5.58          ALTA
REF-05    RUTA-X99  NULL    13.2           NULL          CRITICA
```

## E3 — Auditoría de Join y Shuffle

Sobre un DataFrame de streaming, `df.explain(True)` solo resuelve los planes lógicos. El plan optimizado y el físico devuelven
`AnalysisException: Queries with streaming sources must be executed with writeStream.start()`. Por eso el script llama a
`query.explain(True)` sobre la `StreamingQuery` después de procesar el primer micro-lote. Extracto del plan físico:

```text
*(2) Project [..., round((temperatura_c - temp_media_c), 2) AS desviacion_c, CASE WHEN (temperatura_c >= 12.0) THEN CRITICA ELSE ALTA END AS nivel_alerta, ...]
+- *(2) BroadcastHashJoin [id_ruta#36], [id_ruta#0], LeftOuter, BuildRight, false
   :- *(2) Project [datos.id_envio, datos.id_ruta, datos.temperatura_c, datos.marca_tiempo]
   :  +- Project [from_json(...) AS datos]
   :     +- Filter (isnotnull(value) AND (from_json(...).temperatura_c > 8.0))
   :        +- MicroBatchScan [...] KafkaSourceProvider$KafkaScan
   +- BroadcastExchange HashedRelationBroadcastMode(List(input[0, string, false]),false)
      +- *(1) Filter isnotnull(id_ruta#0)
         +- *(1) ColumnarToRow
            +- FileScan parquet [id_ruta,temp_media_c,zona] ... PushedFilters: [IsNotNull(id_ruta)]
```

Métricas de la Web UI (pestaña *Stages*). La captura es de una ejecución distinta a la del resultado de E2, con tres micro-lotes:

| Stage | Micro-lote | Origen | Tareas | Input | Output | Shuffle R/W |
|---|---|---|---|---|---|---|
| 0 | — | `spark.read.parquet` (carga inicial del catálogo) | 1 | — | — | vacío |
| 1 | 0 | lectura de `resumen_rutas` para el `BroadcastExchange` | 5 | 5.6 KiB | — | vacío |
| 2 | 0 | Kafka → filtro → join → Parquet | 1 | — | 959 B | vacío |
| 3 | 1 | lectura de `resumen_rutas` para el `BroadcastExchange` | 5 | 5.6 KiB | — | vacío |
| 4 | 1 | Kafka → filtro → join → Parquet | 1 | — | 2.3 KiB | vacío |
| 5 | 2 | lectura de `resumen_rutas` para el `BroadcastExchange` | 5 | 5.6 KiB | — | vacío |
| 6 | 2 | Kafka → filtro → join → Parquet | 1 | — | 2.3 KiB | vacío |

![Shuffle](/docs/img/E3.png)

**¿Aplica Catalyst un BroadcastHashJoin sobre `catalogo_rutas`?** Sí. La tabla tiene 13 filas, una por ruta, y ocupa unos pocos KB.
Eso queda muy por debajo de `spark.sql.autoBroadcastJoinThreshold`, que por defecto es de 10 MB [1], así que el plan físico muestra
`BroadcastHashJoin LeftOuter, BuildRight` sobre un `BroadcastExchange`. En cada micro-lote, Spark lee la tabla estática, la difunde
a los ejecutores y hace el join en local contra una tabla hash en memoria. Un `SortMergeJoin`, en cambio, necesita un `Exchange hashpartitioning`
(shuffle por red y disco) y un `Sort` de **ambos** lados **en cada micro-lote**. En streaming eso añade latencia en cada trigger
y tráfico de red repetido [1], [3]. Además, el `LEFT OUTER` con el stream a la izquierda es uno de los joins stream-static que admite Structured Streaming [3].

**Web UI frente a la práctica anterior.** La semana pasada el micro-lote se ejecutaba en un único *Stage 0*
(`MicroBatchScan → Filter → Project`), con 0 B de *Shuffle Read/Write* y 2 registros escritos. Ahora cada micro-lote tiene 2 stages.
El stage añadido por el join (*Stages 1, 3 y 5*) lee los 5.6 KiB del catálogo con 5 tareas para difundirlo, y se repite en cada micro-lote
porque cada uno es una ejecución nueva de la consulta. El otro (*Stages 2, 4 y 6*) sigue siendo una única etapa de 1 tarea sin shuffle,
aunque ahora también hace el join antes de escribir. Como no aparece ningún `Exchange hashpartitioning`, el join no ha añadido tráfico de shuffle:
lo único que cuesta es leer y difundir la tabla pequeña en cada micro-lote [2]. Con un `SortMergeJoin`, según su plan físico, cada micro-lote
tendría 3 stages en lugar de 2, con shuffle y ordenación de los dos lados cada vez.

## Referencias

[1] Apache Software Foundation, "Performance Tuning — Spark SQL, DataFrames and Datasets Guide," *Apache Spark Documentation*. [En línea]. Disponible: https://spark.apache.org/docs/latest/sql-performance-tuning.html. [Accedido: 10-dic-2026].

[2] Apache Software Foundation, "Web UI," *Apache Spark Documentation*. [En línea]. Disponible: https://spark.apache.org/docs/latest/web-ui.html. [Accedido: 10-dic-2026].

[3] Apache Software Foundation, "Structured Streaming Programming Guide — Stream-static Joins," *Apache Spark Documentation*. [En línea]. Disponible: https://spark.apache.org/docs/latest/streaming/index.html. [Accedido: 10-dic-2026].
 