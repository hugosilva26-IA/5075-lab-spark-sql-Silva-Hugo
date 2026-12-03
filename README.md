# Práctica 5075: Procesamiento Batch y Streaming con Spark SQL, HDFS y Kafka

**Alumno:** Hugo Silva  
**Curso:** Especialización en Inteligencia Artificial y Big Data

## 1. ¿En qué consiste este proyecto?

En esta práctica he creado un entorno Big Data utilizando Docker Compose para procesar datos de envíos logísticos mediante dos tipos de procesamiento que trabajan de forma complementaria:

1. **Procesamiento por lotes (Batch):** A partir de un archivo CSV histórico (`telemetria_envios.csv`) almacenado en HDFS, he utilizado Spark SQL para limpiar los registros con valores nulos o retrasos negativos. Después, he calculado el número total de envíos y las medias de retraso y temperatura por ruta y zona. Los resultados se guardan en formato Parquet, con compresión Snappy y organizados en carpetas según la zona.

2. **Procesamiento en tiempo real (Streaming):** Mediante Apache Kafka y PySpark Structured Streaming, he desarrollado un sistema que recibe datos de sensores en tiempo real. Utilizando vistas temporales (`createOrReplaceTempView`) y consultas SQL (`spark.sql`), se detectan los envíos que superan los `8.0 °C`, generando alertas de posibles roturas de la cadena de frío. Estas alertas se almacenan en HDFS y se utiliza checkpointing para facilitar la recuperación del proceso si se interrumpe.

## 2. Estructura del proyecto

```text
5075-lab-spark-sql-Silva-Hugo/
├── .gitignore
├── sql/
│   └── etl_logistica.sql
├── src/
│   └── streaming_alertas_sql.py
├── docs/
│   └── informe_evidencias.pdf
│   └── img 
└── README.md
```

- `.gitignore`: excluye archivos locales, registros y datos temporales.
- `sql/etl_logistica.sql`: contiene las consultas SQL del procesamiento Batch.
- `src/streaming_alertas_sql.py`: contiene el script Python para el procesamiento Streaming.
- `docs/informe_evidencias.pdf`: incluye las capturas, explicaciones y referencias bibliográficas de la práctica.
- `README.md`: contiene la descripción del proyecto y las instrucciones de ejecución.

## 3. Requisitos previos

Para ejecutar el proyecto es necesario disponer de:

- Docker Desktop o Docker Engine.
- Docker Compose.
- Al menos 6 GB de RAM disponibles para ejecutar los servicios de HDFS, Spark y Kafka.
- Los archivos del proyecto y el entorno Docker correctamente configurados.

## 4. Puesta en marcha del proyecto

### 4.1. Arrancar los contenedores

Desde la carpeta donde se encuentra el archivo `docker-compose.yml`, ejecutamos:

```bash
docker compose up -d
```

Este comando inicia los servicios necesarios para trabajar con HDFS, Spark y Kafka.

### 4.2. Crear las carpetas en HDFS y subir el CSV

Creamos las carpetas necesarias para almacenar los datos originales, los resultados procesados, las alertas y los checkpoints:

```bash
docker exec -it namenode hdfs dfs -mkdir -p /datos/raw /datos/curated /datos/alertas_termicas /checkpoints/alertas_termicas
```

A continuación, subimos el archivo CSV a HDFS:

```bash
docker exec -it namenode hdfs dfs -put -f /lab-data/telemetria_envios.csv /datos/raw/
```

### 4.3. Ejecutar el procesamiento Batch con Spark SQL

Primero copiamos el archivo SQL al contenedor de Spark:

```bash
docker cp sql/etl_logistica.sql spark-master:/tmp/etl_logistica.sql
```

Después ejecutamos el procesamiento Batch:

```bash
docker exec -it spark-master bash -c "cd /tmp && /opt/spark/bin/spark-sql --master spark://spark-master:7077 -f /tmp/etl_logistica.sql"
```

Para comprobar que se han generado los resultados en HDFS:

```bash
docker exec -it namenode hdfs dfs -ls -R /datos/curated/resumen_rutas/
```

### 4.4. Preparar Kafka y arrancar el procesamiento Streaming

Primero creamos el topic donde se recibirán los datos de los sensores:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic telemetria-sensores --bootstrap-server kafka:29092 --partitions 1 --replication-factor 1
```

A continuación, copiamos el script de Python al contenedor de Spark:

```bash
docker cp src/streaming_alertas_sql.py spark-master:/tmp/streaming_alertas_sql.py
```

Ejecutamos el procesamiento Streaming:

```bash
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  /tmp/streaming_alertas_sql.py
```

El programa permanecerá ejecutándose y escuchando los mensajes que lleguen desde Kafka.

### 4.5. Enviar mensajes de prueba desde Kafka

En otra terminal, iniciamos el productor de consola de Kafka:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --topic telemetria-sensores --bootstrap-server kafka:29092
```

Introducimos algunos mensajes de prueba en formato JSON:

```json
{"id_envio":"ENV-9001","id_ruta":"RUTA-N01","temperatura_c":4.5,"marca_tiempo":"2026-12-01 10:00:00"}
{"id_envio":"ENV-9002","id_ruta":"RUTA-S02","temperatura_c":9.4,"marca_tiempo":"2026-12-01 10:00:10"}
{"id_envio":"ENV-9004","id_ruta":"RUTA-O01","temperatura_c":11.2,"marca_tiempo":"2026-12-01 10:00:30"}
```

Los registros que superen los `8.0 °C` deberán generar alertas térmicas.

### 4.6. Consultar las alertas y comprobar los checkpoints

Para consultar las alertas almacenadas en formato Parquet desde Spark SQL:

```bash
docker exec -it spark-master bash -c "cd /tmp && /opt/spark/bin/spark-sql --master spark://spark-master:7077 -e 'SELECT * FROM parquet.\`hdfs://namenode:9000/datos/alertas_termicas/\` ORDER BY id_envio;'"
```

Para comprobar que se han creado los archivos de checkpoint en HDFS:

```bash
docker exec -it namenode hdfs dfs -ls -R /checkpoints/alertas_termicas/
```

Estos archivos permiten recuperar el estado del procesamiento Streaming en caso de interrupción.

## 5. Interfaces web

Durante la ejecución del proyecto se pueden consultar las siguientes interfaces:

| Servicio | Dirección |
|---|---|
| Spark UI (durante la ejecución de un trabajo) | http://localhost:4040 |
| Spark Master | http://localhost:8080 |
| HDFS NameNode | http://localhost:9870 |

## 6. Detener el entorno

Para detener los contenedores sin eliminar los volúmenes ni los datos almacenados, ejecutamos:

```bash
docker compose down
```

**Importante:** No utilizar `docker compose down -v` si queremos conservar los datos, ya que este comando también elimina los volúmenes asociados al entorno.

---

**Fin del README**