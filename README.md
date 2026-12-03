# Práctica 5075: Procesamiento Batch y Streaming con Spark SQL

**Alumno:** Hugo Silva  
**Ciclo:** Especialización en Inteligencia Artificial y Big Data

## Objetivo

La práctica implementa un flujo de procesamiento de datos logísticos con Docker Compose, HDFS, Apache Spark SQL y Kafka. El trabajo cubre dos partes complementarias:

- **Batch:** Spark SQL lee `telemetria_envios.csv` desde HDFS, descarta filas sin temperatura y con retraso negativo, y calcula el total de envíos y las medias de retraso y temperatura por ruta y zona. El resultado se materializa como tabla Parquet particionada por zona en `/datos/curated/resumen_rutas/`.
- **Streaming:** PySpark Structured Streaming consume mensajes JSON del topic `telemetria-sensores`. Una consulta Spark SQL selecciona temperaturas superiores a `8.0 °C` y escribe las alertas en Parquet en HDFS. El checkpoint persistente queda en `/checkpoints/alertas_termicas/`.

## Entregables y estructura

```text
.
├── docker-compose.yml
├── hadoop.env
├── sql/
│   └── etl_logistica.sql
├── src/
│   └── streaming_alertas_sql.py
├── docs/
│   ├── informe_evidencias.pdf
│   └── img/
│       ├── evidencia1_E1.png
│       ├── evidencia1_E2.png
│       ├── evidencia1_E3.png
│       ├── evidencia1_E4.png
│       ├── evidencia1_E5.png
│       ├── evidencia2_E1.png
│       ├── evidencia2_E2.png
│       ├── evidencia2_E4.png
│       ├── evidencia2_E5.png
│       └── evidencia3_E4.png
└── README.md
```

- `docker-compose.yml` define HDFS (NameNode y DataNode), Kafka en modo KRaft, Spark (master y worker), PostgreSQL para DWH y Adminer.
- `hadoop.env` contiene la configuración de Hadoop usada por los contenedores.
- `sql/etl_logistica.sql` implementa y consulta el procesamiento Batch.
- `src/streaming_alertas_sql.py` implementa el consumo, filtrado y escritura del flujo Streaming.
- `docs/informe_evidencias.pdf` es el informe principal de la entrega, con el desarrollo y las evidencias de la práctica.
- `docs/img/` contiene las capturas del informe también como archivos de imagen independientes, para que el profesor pueda abrirlas y ampliarlas fácilmente si las imágenes incrustadas en el PDF no se visualizan bien.
- `lab-data/` es una carpeta local de intercambio que se monta como `/lab-data` dentro de los contenedores. Está excluida de Git y se utiliza para compartir el CSV y los scripts con los servicios del laboratorio.

## Requisitos

- Docker Desktop o Docker Engine con Docker Compose.
- Acceso a Internet al ejecutar `spark-submit` por primera vez para descargar el conector Kafka de Spark, salvo que ya esté disponible en la caché.
- Memoria suficiente para los servicios del Compose. El consumo depende de la configuración de Docker Desktop y del equipo; se recomienda asignar al menos 6 GB.
- El fichero de entrada `telemetria_envios.csv`, proporcionado para la práctica.

## Ejecución

Los comandos siguientes se ejecutan desde la raíz del proyecto. En Windows se pueden pegar en PowerShell; los comandos Docker son iguales en Linux/macOS.

### 1. Preparar los datos y arrancar los servicios

Primero, crea la carpeta compartida `lab-data` y copia en ella el CSV y los dos scripts del proyecto:

```powershell
New-Item -ItemType Directory -Force lab-data
Copy-Item RUTA\AL\telemetria_envios.csv lab-data\telemetria_envios.csv
Copy-Item .\sql\etl_logistica.sql .\lab-data\etl_logistica.sql
Copy-Item .\src\streaming_alertas_sql.py .\lab-data\streaming_alertas_sql.py
```

Sustituye `RUTA\AL\` por la ubicación real del CSV.

A continuación, inicia los servicios:

```powershell
docker compose up -d
```

El volumen `./lab-data` se monta como `/lab-data` en NameNode, DataNode, Spark Master y Spark Worker. De esta forma, los contenedores pueden acceder a los archivos compartidos.

### 2. Cargar el CSV en HDFS

Crea las carpetas necesarias en HDFS y copia el CSV desde la carpeta compartida:

```powershell
docker exec namenode hdfs dfs -mkdir -p /datos/raw /datos/curated /datos/alertas_termicas /checkpoints/alertas_termicas
docker exec namenode hdfs dfs -put -f /lab-data/telemetria_envios.csv /datos/raw/
```

### 3. Ejecutar el procesamiento Batch

Ejecuta el script SQL desde Spark Master:

```powershell
docker exec spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 -f /lab-data/etl_logistica.sql
```

El script crea la tabla `resumen_rutas` en formato Parquet. Comprueba los ficheros resultantes con:

```powershell
docker exec namenode hdfs dfs -ls -R /datos/curated/resumen_rutas/
```

### 4. Iniciar el Streaming

Crea el topic de Kafka. Si ya existe, puedes continuar con el siguiente paso:

```powershell
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic telemetria-sensores --bootstrap-server kafka:29092 --partitions 1 --replication-factor 1
```

Inicia el proceso Streaming en una terminal. Déjalo ejecutándose mientras produces los mensajes:

```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /lab-data/streaming_alertas_sql.py
```

### 5. Enviar mensajes de prueba

En otra terminal, inicia el productor de Kafka:

```powershell
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --topic telemetria-sensores --bootstrap-server kafka:29092
```

Escribe cada objeto JSON en una línea. Envía al menos estos seis mensajes: tres están bajo el umbral y tres deben generar alertas.

```json
{"id_envio":"ENV-9001","id_ruta":"RUTA-N01","temperatura_c":4.5,"marca_tiempo":"2026-12-01 10:00:00"}
{"id_envio":"ENV-9002","id_ruta":"RUTA-S02","temperatura_c":9.4,"marca_tiempo":"2026-12-01 10:00:10"}
{"id_envio":"ENV-9003","id_ruta":"RUTA-E01","temperatura_c":6.1,"marca_tiempo":"2026-12-01 10:00:20"}
{"id_envio":"ENV-9004","id_ruta":"RUTA-O01","temperatura_c":11.2,"marca_tiempo":"2026-12-01 10:00:30"}
{"id_envio":"ENV-9005","id_ruta":"RUTA-N02","temperatura_c":7.8,"marca_tiempo":"2026-12-01 10:00:40"}
{"id_envio":"ENV-9006","id_ruta":"RUTA-S03","temperatura_c":8.6,"marca_tiempo":"2026-12-01 10:00:50"}
```

La aplicación utiliza `startingOffsets=latest`, por lo que procesa los mensajes producidos después de iniciar el Streaming.

### 6. Verificar las alertas y probar la resiliencia

Comprueba que existen los ficheros Parquet de salida y el checkpoint:

```powershell
docker exec namenode hdfs dfs -ls -R /datos/alertas_termicas/
docker exec namenode hdfs dfs -ls -R /checkpoints/alertas_termicas/
```

Consulta las alertas guardadas. Deben aparecer únicamente ENV-9002, ENV-9004 y ENV-9006:

```powershell
docker exec spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 -e 'SELECT * FROM parquet.`hdfs://namenode:9000/datos/alertas_termicas/` ORDER BY id_envio'
```

Para realizar la prueba de recuperación exigida en el laboratorio:

1. Pulsa `Ctrl+C` en la terminal de `spark-submit` para detener el Streaming.
2. Con el productor Kafka todavía disponible, envía dos mensajes nuevos con temperaturas superiores a `8.0 °C`, por ejemplo `ENV-9007` a `9.1` y `ENV-9008` a `10.2`.
3. Vuelve a lanzar exactamente el mismo comando `spark-submit` de la fase anterior, conservando `/checkpoints/alertas_termicas/`.
4. Comprueba en HDFS y en la consulta Parquet que las dos alertas nuevas aparecen junto con las anteriores.

El reinicio con el checkpoint permite continuar desde los offsets guardados. No borres el directorio de checkpoint entre la parada y el reinicio.

Para terminar el productor, pulsa `Ctrl+C`.

### 7. Auditar Catalyst y Spark Web UI

El script Batch incluye `EXPLAIN EXTENDED` para mostrar las fases del plan lógico y físico de Catalyst. Revisa esa salida al ejecutar el SQL y documenta en el informe qué operaciones aparecen en el plan.

En particular, comprueba si el filtro de temperatura y retraso se empuja hacia la lectura y si se podan columnas que no necesita la agregación. Describe únicamente las optimizaciones que observes en la salida.

Mientras la aplicación está activa, abre [Spark Master UI](http://localhost:8080) para localizar la aplicación y [Spark UI](http://localhost:4040) para inspeccionarla.

En **SQL / DataFrame** y **DAG Visualization**, identifica la agregación que provoca el shuffle y el intercambio entre etapas. En **Stages** y **Event Timeline**, registra la duración de tareas, el tiempo de cómputo en executors y los valores de **Shuffle Read/Write** que muestre la ejecución.

Añade capturas y una interpretación de esos valores al informe. Las cifras dependen de la ejecución y no se presuponen en este README.

Como conclusión técnica, el Batch materializa una tabla columnar particionada para consultas por zona, mientras que el Streaming utiliza SQL para interpretar y filtrar eventos procedentes de Kafka. El checkpoint permite conservar la información necesaria para recuperar la lectura tras una parada.

## Servicios e interfaces

| Servicio | Dirección desde el equipo anfitrión |
|---|---|
| Spark Master UI | [http://localhost:8080](http://localhost:8080) |
| Spark Worker UI | [http://localhost:8081](http://localhost:8081) |
| Spark UI de una aplicación activa | [http://localhost:4040](http://localhost:4040) |
| HDFS NameNode UI | [http://localhost:50070](http://localhost:50070) |
| Kafka (cliente desde el anfitrión) | `localhost:9092` |
| PostgreSQL DWH | `localhost:5433` (base/usuario/contraseña: `dwh`) |
| Adminer | [http://localhost:8082](http://localhost:8082) (servidor: `postgres-dwh`) |

PostgreSQL y Adminer forman parte del entorno Docker disponible como infraestructura DWH. Los scripts Batch y Streaming descritos en esta práctica escriben sus resultados en HDFS.

## Evidencias de la entrega

El informe `docs/informe_evidencias.pdf` recoge las capturas, la explicación técnica y las referencias.

La carpeta `docs/img/` incluye esas capturas también como imágenes independientes para que el profesor pueda abrirlas y ampliarlas si no se visualizan bien dentro del PDF.

El README explica cómo reproducir las fases de la práctica. Las capturas y los resultados observados se documentan en el informe.

## Detener el entorno

Para detener los servicios:

```powershell
docker compose down
```

Este comando conserva los volúmenes persistentes de HDFS, Kafka y PostgreSQL.

Si ejecutas:

```powershell
docker compose down -v
```

también se eliminan esos volúmenes y sus datos.
