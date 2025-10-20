import os
from pyspark.sql import SparkSession, functions as F, types as T


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
KAFKA_MAVEN_PACKAGE = os.getenv(
    "KAFKA_MAVEN_PACKAGE",
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
)
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "patient_vitals")


def build_spark(app_name: str = "RPMSparkJob") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.jars.packages", KAFKA_MAVEN_PACKAGE)
        .getOrCreate()
    )


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    # Parse JSON payloads
    schema = T.StructType(
        [
            T.StructField("patient_id", T.StringType()),
            T.StructField("blood_pressure", T.StringType()),
            T.StructField("heart_rate", T.DoubleType()),
            T.StructField("temperature", T.DoubleType()),
            T.StructField("spo2", T.DoubleType()),
            T.StructField("ts", T.StringType()),
        ]
    )

    json_df = raw.select(F.from_json(F.col("value").cast("string"), schema).alias("data"))
    vitals = (
        json_df.select(
            F.col("data.patient_id").alias("patient_id"),
            F.col("data.blood_pressure").alias("blood_pressure"),
            F.col("data.heart_rate").alias("heart_rate"),
            F.col("data.temperature").alias("temperature"),
            F.col("data.spo2").alias("spo2"),
            F.to_timestamp("data.ts").alias("event_time"),
        )
    )

    # Anomaly alerts: hr > 120 or spo2 < 92
    anomalies = vitals.where((F.col("heart_rate") > 120) | (F.col("spo2") < 92))
    anomaly_q = (
        anomalies.select(
            "patient_id",
            "heart_rate",
            "spo2",
            "event_time",
        )
        .writeStream.outputMode("append")
        .format("console")
        .option("truncate", False)
        .option("numRows", 50)
        .queryName("anomaly_console")
        .start()
    )

    print("🚨 Real-time Anomaly Detection Started!")
    print("Alert rules: Heart Rate > 120 OR SpO2 < 92")
    print("Waiting for patient data...")
    print("-" * 50)

    anomaly_q.awaitTermination()


if __name__ == "__main__":
    main()


