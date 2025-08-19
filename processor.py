import uuid
from pyspark.sql import SparkSession
from pyspark.sql.functions import (from_json, col, window, avg, to_timestamp,
                                   current_timestamp, to_json, struct)
from pyspark.sql.types import (StructType, StructField, IntegerType,
                               DoubleType, StringType)
import os

# JARи для Kafka
os.environ["PYSPARK_SUBMIT_ARGS"] = (
    "--packages org.apache.spark:spark-streaming-kafka-0-10_2.12:3.5.1,"
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 pyspark-shell"
)

kafka_config = {
    "bootstrap_servers": "77.81.230.104:9092",
    "username": "admin",
    "password": "VawEzo1ikLtrA8Ug8THa",
    "security_protocol": "SASL_PLAINTEXT",
    "sasl_mechanism": "PLAIN",
}

spark = (SparkSession.builder.appName("KafkaStreaming")
         .master("local[*]")
         .config("spark.sql.debug.maxToStringFields", "200")
         .config("spark.sql.columnNameLengthThreshold", "200")
         .getOrCreate())

# --- 1) Конфіг алертів (правильні типи)
alerts_df = (spark.read.csv("./data/alerts_conditions.csv", header=True, inferSchema=True)
             .selectExpr(
                 "cast(id as int) as id",
                 "cast(humidity_min as double) as h_min",
                 "cast(humidity_max as double) as h_max",
                 "cast(temperature_min as double) as t_min",
                 "cast(temperature_max as double) as t_max",
                 "cast(code as string) as code",
                 "message"
             ))

# --- 2) Вхід з Kafka
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", kafka_config["bootstrap_servers"])
       .option("kafka.security.protocol", kafka_config["security_protocol"])
       .option("kafka.sasl.mechanism", kafka_config["sasl_mechanism"])
       .option("kafka.sasl.jaas.config",
               f'org.apache.kafka.common.security.plain.PlainLoginModule required '
               f'username="{kafka_config["username"]}" password="{kafka_config["password"]}";')
       .option("subscribe", "building_sensors_yevhenia")
       .option("startingOffsets", "earliest")
       .option("maxOffsetsPerTrigger", "300")
       .load())

# --- 3) Схема + парсинг часу (рядок -> timestamp)
json_schema = StructType([
    StructField("sensor_id", IntegerType(), True),
    StructField("timestamp", StringType(), True),      # 'YYYY-MM-dd HH:mm:ss'
    StructField("temperature", DoubleType(), True),
    StructField("humidity", DoubleType(), True),
])

parsed = (
    raw.selectExpr("CAST(value AS STRING) AS json")
       .select(from_json(col("json"), json_schema).alias("r")).select("r.*")
       .withColumn("event_time", to_timestamp("timestamp", "yyyy-MM-dd HH:mm:ss"))
)

# --- 4) Вікна + агрегації
win = (parsed
       .withWatermark("event_time", "2 minutes")                         # ↑ на час дебагу
       .groupBy(window(col("event_time"), "1 minute", "30 seconds"))
       .agg(avg("temperature").alias("t_avg"),
            avg("humidity").alias("h_avg")))

# --- 5) Cross join і фільтр з підтримкою -999
alerts = (win.crossJoin(alerts_df)
    .where(
        ((col("t_min")==-999) | (col("t_avg") >= col("t_min"))) &
        ((col("t_max")==-999) | (col("t_avg") <= col("t_max"))) &
        ((col("h_min")==-999) | (col("h_avg") >= col("h_min"))) &
        ((col("h_max")==-999) | (col("h_avg") <= col("h_max")))
    )
    .select("window","t_avg","h_avg","code","message"))

alerts.writeStream.trigger(processingTime="10 seconds") \
    .outputMode("update").format("console") \
    .option("truncate","false").start()

# --- 6) Підготовка повідомлення до Kafka
out_df = (alerts.withColumn("timestamp", current_timestamp())
          .withColumn("key", col("code"))
          .selectExpr(
              "CAST(key AS STRING) AS key",
              """to_json(named_struct(
                     'window', window,
                     't_avg', t_avg,
                     'h_avg', h_avg,
                     'code', code,
                     'message', message,
                     'timestamp', timestamp)) AS value"""
          ))

out_df.writeStream.format("kafka") \
    .option("kafka.bootstrap.servers", kafka_config["bootstrap_servers"]) \
    .option("kafka.security.protocol", kafka_config["security_protocol"]) \
    .option("kafka.sasl.mechanism", kafka_config["sasl_mechanism"]) \
    .option("kafka.sasl.jaas.config",
            f'org.apache.kafka.common.security.plain.PlainLoginModule required username="{kafka_config["username"]}" password="{kafka_config["password"]}";') \
    .option("topic", "alerts_greenmoon") \
    .option("checkpointLocation", "./checkpoints/alerts") \
    .outputMode("append").start().awaitTermination()

# тимчасовий вивід сирих повідомлень з Kafka (для діагностики)
raw.selectExpr("CAST(value AS STRING) AS value") \
   .writeStream.format("console") \
   .option("truncate", "false") \
   .start()

# запускаємо всі стріми та чекаємо будь‑якого завершення
spark.streams.awaitAnyTermination()

