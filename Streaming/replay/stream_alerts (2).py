"""Spark Structured Streaming heat-alert job.

Fish gauges are checked with the 7-day mean (>= 5 of 7 days),
plant gauges with the 30-day mean (>= 20 of 30 days),
matching how each species' threshold (P95) was built in the atlas.

Usage:  python stream_alerts.py [YEAR] [RUN_SECONDS]
        python stream_alerts.py 2024          # writes gs://.../us/stream_2024/
        python stream_alerts.py 2021          # writes gs://.../us/stream_2021/
        python stream_alerts.py 2024 300      # short demo run (5 minutes)
"""
import sys
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

YEAR    = sys.argv[1] if len(sys.argv) > 1 else "2024"
RUN_SEC = int(sys.argv[2]) if len(sys.argv) > 2 else 1500      # ~25 min covers a 122-day replay
GCS, BOOT = "gs://living-temps-226-data/us", "localhost:9092"
OUT, CKPT = f"{GCS}/stream_{YEAR}/alerts", f"{GCS}/stream_{YEAR}/_checkpoint"

spark = (SparkSession.builder.appName(f"living-temps-alerts-{YEAR}")
         .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
         .config("spark.hadoop.fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
         .config("spark.hadoop.fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS")
         .config("spark.driver.memory", "4g")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# ---- static side: thresholds + whether the limiting species is a fish or a plant ----
grp = (spark.read.parquet(f"{GCS}/atlas").where("match_km = 2")
            .select(F.col("species").alias("most_sensitive_species"), "group").distinct())
th = (spark.read.parquet(f"{GCS}/gauge_thresholds")
           .join(grp, "most_sensitive_species", "left")
           .fillna({"group": "fish"})
           .cache())
print("thresholds:", th.count(), "| by group:",
      {r["group"]: r["count"] for r in th.groupBy("group").count().collect()}, flush=True)

# ---- streaming side: readings from Kafka ----
schema = StructType([StructField("site_id", StringType()), StructField("date", StringType()),
                     StructField("t7_mean_c", DoubleType()), StructField("n_days_7", LongType()),
                     StructField("t30_mean_c", DoubleType()), StructField("n_days_30", LongType())])

readings = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOT)
            .option("subscribe", "gauge-readings").option("startingOffsets", "earliest").load()
            .select(F.from_json(F.col("value").cast("string"), schema).alias("j")).select("j.*"))

is_plant = F.col("group") == "plant"
alerts = (readings.join(F.broadcast(th), "site_id")                       # stream-static join
          .withColumn("t_mean_c", F.when(is_plant, F.col("t30_mean_c")).otherwise(F.col("t7_mean_c")))
          .withColumn("enough_days", F.when(is_plant, F.col("n_days_30") >= 20)
                                      .otherwise(F.col("n_days_7") >= 5))
          .where(F.col("enough_days") & (F.col("t_mean_c") > F.col("threshold_c")))
          .select("site_id", F.to_date("date").alias("day"), "group",
                  F.round("t_mean_c", 2).alias("t_mean_c"), "threshold_c",
                  "most_sensitive_species", "atlas_level",
                  F.round(F.col("t_mean_c") - F.col("threshold_c"), 2).alias("excess_c"),
                  F.current_timestamp().alias("detected_at")))

def to_sinks(df, batch_id):                                               # two outputs per micro-batch
    df.persist()
    n = df.count()
    if n:
        df.write.mode("append").parquet(OUT)                              # the alerts table
        (df.select(F.col("site_id").alias("key"), F.to_json(F.struct(*df.columns)).alias("value"))
           .write.format("kafka").option("kafka.bootstrap.servers", BOOT)
           .option("topic", "alerts").save())                             # the alerts topic
    print(f"batch {batch_id}: {n} alerts", flush=True)
    df.unpersist()

q = (alerts.writeStream.foreachBatch(to_sinks).option("checkpointLocation", CKPT)
     .trigger(processingTime="10 seconds").start())
q.awaitTermination(RUN_SEC)
q.processAllAvailable(); q.stop()

# ---- summary ----
try:
    a = spark.read.parquet(OUT)
except Exception:
    print("no alerts were written"); sys.exit(0)
print(f"\n{YEAR}: {a.count()} alert gauge-days at {a.select('site_id').distinct().count()} gauges")
a.groupBy("group").count().show()
a.groupBy("most_sensitive_species", "group").count().orderBy(F.desc("count")).show(10, truncate=False)
