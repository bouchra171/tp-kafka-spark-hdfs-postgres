from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("KafkaToHDFS").getOrCreate()

df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "events.api")
    .load()
)

df.selectExpr("CAST(value AS STRING)") \
.writeStream \
.format("text") \
.option("path", "hdfs://namenode:8020/raw") \
.option("checkpointLocation", "/tmp/check") \
.start() \
.awaitTermination()