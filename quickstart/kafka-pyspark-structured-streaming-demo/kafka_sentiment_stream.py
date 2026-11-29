from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, when


KAFKA_BOOTSTRAP_SERVERS = "broker:9092"
KAFKA_TOPIC = "tap"
MODEL_PATH = "/opt/tap/models/sentitap"


def main():
    spark = SparkSession.builder.appName("KafkaSentimentStructuredStreaming").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    model = PipelineModel.load(MODEL_PATH)
    messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
        .select(
            col("timestamp"),
            col("value").cast("string").alias("text"),
        )
    )

    predictions = (
        model.transform(messages)
        .select(
            "timestamp",
            "text",
            col("prediction").cast("int").alias("sentiment_class"),
            when(col("prediction") == lit(4), "positive").otherwise("negative").alias(
                "sentiment"
            ),
        )
    )

    predictions.writeStream.format("console").option("truncate", False).start().awaitTermination()
    spark.stop()


if __name__ == "__main__":
    main()
