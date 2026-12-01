
-- 1. Crear una vista temporal para leer el CSV desde HDFS.

CREATE OR REPLACE TEMP VIEW telemetria_raw
USING csv
OPTIONS (
    path 'hdfs://namenode:9000/datos/raw/telemetria_envios.csv',
    header 'true',
    inferSchema 'true'
);


-- 2. Crear la tabla resumen_rutas en formato Parquet.
-- Se excluyen temperaturas nulas y retrasos negativos.
-- Los datos se agrupan por ruta y zona.

CREATE TABLE resumen_rutas
USING PARQUET
PARTITIONED BY (zona)
LOCATION 'hdfs://namenode:9000/datos/curated/resumen_rutas/'
AS
SELECT
    id_ruta,
    zona,
    COUNT(*) AS total_envios,
    ROUND(AVG(retraso_min), 2) AS retraso_medio_min,
    ROUND(AVG(temperatura_c), 2) AS temp_media_c
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0
GROUP BY id_ruta, zona;


-- 3. Mostrar el plan de ejecución y las optimizaciones de Spark.

EXPLAIN EXTENDED
SELECT
    id_ruta,
    zona,
    COUNT(*) AS total_envios,
    ROUND(AVG(retraso_min), 2) AS retraso_medio_min,
    ROUND(AVG(temperatura_c), 2) AS temp_media_c
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0
GROUP BY id_ruta, zona;
