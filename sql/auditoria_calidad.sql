-- Registramos una vista temporal telemetria_raw sobre el fichero CSV
CREATE OR REPLACE TEMPORARY VIEW telemetria_raw
USING csv
OPTIONS (
    path "hdfs://namenode:9000/datos/raw/telemetria_envios.csv",
    header "true",
    inferSchema "true"
);

CREATE OR REPLACE TABLE batch_rechazados
USING parquet
LOCATION "hdfs://namenode:9000/datos/cuarentena/batch_rechazados/"
AS
SELECT
    *,
    CASE
        WHEN temperatura_c IS NULL THEN 'TEMP_NULA'
        WHEN retraso_min < 0 THEN 'RETRASO_NEGATIVO'
        WHEN temperatura_c IS NULL AND retraso_min < 0 THEN 'MULTIPLE'
    END AS motivo_rechazo
FROM telemetria_raw
WHERE temperatura_c IS NULL OR retraso_min < 0;

SELECT
    COUNT(*) AS total_registros_leidos,
    COUNT(*) FILTER (WHERE temperatura_c IS NOT NULL AND retraso_min >= 0) AS registros_validos
    COUNT(*) FILTER (WHERE temperatura_c IS NULL OR retraso_min < 0) AS registros_cuarentena
    ROUND(
        (COUNT(*) FILTER (WHERE temperatura_c IS NULL AND retraso_min >= 0) * 100.0 
        / NULLIF(COUNT(*), 0)), 
        2
    ) AS porcentaje_integridad
FROM telemetria_raw;