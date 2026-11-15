from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

GCS, BOOT = "gs://living-temps-226-data/us", "localhost:9092"
OUT, CKPT = f"{GCS}/stream/alerts", f"{GCS}/stream/_checkpoint"

spark = (SparkSession.builder.appName("living-temps-alerts")
         .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
         .config("spark.hadoop.fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
         .config("spark.hadoop.fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS")
         .config("spark.driver.memory", "4g")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema = StructType([StructField("site_id", StringType()), StructField("date", StringType()),
                     StructField("t7_mean_c", DoubleType()), StructField("n_days_7", LongType())])
th = spark.read.parquet(f"{GCS}/gauge_thresholds").cache()
print("thresholds:", th.count())

readings = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOT)
            .option("subscribe", "gauge-readings").option("startingOffsets", "earliest").load()
            .select(F.from_json(F.col("value").cast("string"), schema).alias("j")).select("j.*"))

alerts = (readings.where("n_days_7 >= 5")
          .join(F.broadcast(th), "site_id")
          .where(F.col("t7_mean_c") > F.col("threshold_c"))
          .select("site_id", F.to_date("date").alias("day"), "t7_mean_c", "threshold_c",
                  "most_sensitive_species", "atlas_level",
                  F.round(F.col("t7_mean_c") - F.col("threshold_c"), 2).alias("excess_c"),
                  F.current_timestamp().alias("detected_at")))

def to_sinks(df, batch_id):
    df.persist()
    n = df.count()
    if n:
        df.write.mode("append").parquet(OUT)
        (df.select(F.col("site_id").alias("key"), F.to_json(F.struct(*df.columns)).alias("value"))
           .write.format("kafka").option("kafka.bootstrap.servers", BOOT).option("topic", "alerts").save())
    print(f"batch {batch_id}: {n} alerts", flush=True)
    df.unpersist()

q = (alerts.writeStream.foreachBatch(to_sinks).option("checkpointLocation", CKPT)
     .trigger(processingTime="10 seconds").start())
q.awaitTermination(1500)          # ~25 min: enough for the 122-day replay
q.processAllAvailable(); q.stop()

a = spark.read.parquet(OUT)
print(a.count(), "alert gauge-days at", a.select("site_id").distinct().count(), "gauges")
a.groupBy("most_sensitive_species").count().orderBy(F.desc("count")).show(10)
