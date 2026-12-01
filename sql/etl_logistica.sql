-- Registramos una vista temporal telemetria_raw sobre el fichero CSV
CREATE OR REPLACE TEMPORARY VIEW telemetria_raw
USING csv
OPTIONS (
    path "hdfs://namenode:9000/datos/raw/telemetria_envios.csv",
    header "true",
    inferSchema "true"
);

-- Contruimos la tabla resumen_rutas en formato Parquet particionada por zona y ubicada en hdfs://namenode:9000/datos/curated/resumen_rutas/
CREATE TABLE IF NOT EXISTS resumen_rutas
USING parquet
PARTITIONED BY (zona)
LOCATION "hdfs://namenode:9000/datos/curated/resumen_rutas/"
AS
SELECT 
    id_ruta,
    COUNT(*) AS total_envios,
    ROUND(AVG(retraso_min), 2) AS retraso_medio_min,
    ROUND(AVG(temperatura_c), 2) AS temp_media_c,
    zona
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL 
  AND retraso_min >= 0
GROUP BY id_ruta, zona;

-- Ejecutamos EXPLAIN EXTENDED sobre la consulta SELECT de agregación y documenta brevemente qué optimizaciones aplicó el optimizador Catalyst
EXPLAIN EXTENDED
SELECT
    id_ruta,
    COUNT(*) AS total_envios,
    ROUND(AVG(retraso_min), 2) AS retraso_medio_min,
    ROUND(AVG(temperatura_c), 2) AS temp_media_c
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0
GROUP BY id_ruta, zona;

-- Verificacion
SELECT * FROM resumen_rutas ORDER BY zona, id_ruta;