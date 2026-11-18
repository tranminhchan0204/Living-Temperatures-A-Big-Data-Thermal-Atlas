"""Near-real-time heat alerts from 15-minute USGS readings (Spark Structured Streaming).

Reads raw readings from Kafka topic readings-15min and, per gauge:
  1. cleans readings and sets an event-time watermark (waits up to 2 h for late sensor data)
  2. computes a rolling mean with an event-time SLIDING window
       fish gauges : 7-day mean,  updated every hour,  needs >= 120 of 168 hours with data (like 5 of 7 days)
       plant gauges: 30-day mean, updated every 6 h,   needs >= 480 of 720 hours with data (like 20 of 30 days)
  3. compares it with the gauge's threshold (the same gauge_thresholds as the daily pipeline)
  4. raises ONE event when a gauge goes over its limit ("start") and one when it comes back ("end"),
     instead of an alert every 15 minutes

Outputs
  Kafka topic alerts-15min     : "start" events, in the same fields the ArcGIS pusher already reads
  gs://.../us/stream_15min/episodes/ : every start/end event (Parquet)
  gs://.../us/stream_15min/state_<group>.json : which gauges are currently over their limit

Usage:  python stream_15min.py      (runs until stopped; run the producer alongside it)
"""
import json
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

GCS, BOOT = "gs://living-temps-226-data/us", "localhost:9092"
OUT = f"{GCS}/stream_15min"
IN_TOPIC, ALERT_TOPIC = "readings-15min", "alerts-15min"

#            group    window     slide      min hours with data
RULES = [("fish",  "7 days",  "1 hour",  120),
         ("plant", "30 days", "6 hours", 480)]

spark = (SparkSession.builder.appName("living-temps-15min")
         .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
         .config("spark.hadoop.fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
         .config("spark.hadoop.fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.driver.memory", "5g")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# ---------------------------------------------------------------- static side: thresholds + fish/plant
grp = (spark.read.parquet(f"{GCS}/atlas").where("match_km = 2")
            .select(F.col("species").alias("most_sensitive_species"), "group").distinct())
th = (spark.read.parquet(f"{GCS}/gauge_thresholds").join(grp, "most_sensitive_species", "left")
           .fillna({"group": "fish"})
           .select("site_id", "group", "threshold_c", "most_sensitive_species", "atlas_level").cache())
print("thresholds:", th.count(), flush=True)

# ---------------------------------------------------------------- streaming side: raw readings
schema = StructType([StructField("site_id", StringType()), StructField("ts", StringType()),
                     StructField("temp_c", DoubleType())])
readings = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOT)
            .option("subscribe", IN_TOPIC).option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", 200000)                     # keeps backfill batches a sane size
            .load()
            .select(F.from_json(F.col("value").cast("string"), schema).alias("j")).select("j.*")
            .withColumn("ts", F.to_timestamp("ts"))
            .where(F.col("ts").isNotNull() & F.col("temp_c").between(-1, 40))
            .withWatermark("ts", "2 hours")                              # wait up to 2 h for late sensor data
            .join(F.broadcast(th), "site_id"))                           # stream-static join
# Duplicates are removed by the producer (it never re-sends a gauge's timestamp). A dropDuplicates here
# would add a second stateful operator to each query, which Spark restricts in update mode.


def rolling(group, length, slide):
    """Event-time sliding-window statistics per gauge."""
    return (readings.where(F.col("group") == group)
            .groupBy("site_id", F.window("ts", length, slide))
            .agg(F.avg("temp_c").alias("t_mean_c"),
                 F.max("temp_c").alias("t_max_c"),
                 F.approx_count_distinct(F.date_trunc("hour", "ts")).alias("hours"),
                 F.max("ts").alias("last_ts"),
                 F.first("threshold_c").alias("threshold_c"),
                 F.first("most_sensitive_species").alias("most_sensitive_species"),
                 F.first("atlas_level").alias("atlas_level")))


# ---------------------------------------------------------------- episode logic (pure Python, testable)
def episode_events(current, state, group):
    """current: list of dicts (one per gauge: site_id, as_of, t_mean_c, threshold_c, ...).
    state: {site_id: start time of open episode}. Returns (events, new_state)."""
    events, state = [], dict(state)
    for r in current:
        hot, sid = r["t_mean_c"] > r["threshold_c"], r["site_id"]
        base = {"site_id": sid, "group": group, "as_of": r["as_of"], "day": r["as_of"][:10],
                "t_mean_c": round(r["t_mean_c"], 2), "t_max_c": round(r["t_max_c"], 2),
                "threshold_c": r["threshold_c"], "excess_c": round(r["t_mean_c"] - r["threshold_c"], 2),
                "most_sensitive_species": r["most_sensitive_species"], "atlas_level": r["atlas_level"]}
        if hot and sid not in state:                                     # OK -> over the limit
            state[sid] = r["as_of"]
            events.append({**base, "event": "start", "started": r["as_of"]})
        elif not hot and sid in state:                                   # over -> back below
            events.append({**base, "event": "end", "started": state.pop(sid)})
    return events, state


def make_handler(group, min_hours):
    state_path = f"{OUT}/state_{group}.json".replace("gs://", "")

    def handle(df, batch_id):
        import gcsfs, pandas as pd
        from kafka import KafkaProducer
        fs = gcsfs.GCSFileSystem()

        # the gauge's CURRENT window: the one containing its latest reading, with the earliest end
        latest = Window.partitionBy("site_id")
        first = Window.partitionBy("site_id").orderBy("end")
        cur = (df.withColumn("start", F.col("window.start")).withColumn("end", F.col("window.end"))
                 .withColumn("newest", F.max("last_ts").over(latest))
                 .where((F.col("start") <= F.col("newest")) & (F.col("end") > F.col("newest")))
                 .withColumn("rk", F.row_number().over(first)).where("rk = 1")
                 .where(F.col("hours") >= min_hours)                     # enough data in the window
                 .select("site_id", F.date_format("newest", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("as_of"),
                         "t_mean_c", "t_max_c", "threshold_c", "most_sensitive_species", "atlas_level")
                 .toPandas())
        if cur.empty:
            print(f"[{group}] batch {batch_id}: no complete windows yet", flush=True)
            return

        try:
            with fs.open(state_path) as f: state = json.load(f)
        except FileNotFoundError:
            state = {}
        events, state = episode_events(cur.to_dict("records"), state, group)
        with fs.open(state_path, "w") as f: json.dump(state, f)

        if events:
            ev = pd.DataFrame(events)
            ev.to_parquet(f"{OUT}/episodes/{group}-{batch_id:06d}.parquet", index=False)   # batch id = idempotent name
            starts = ev[ev.event == "start"]
            if len(starts):
                p = KafkaProducer(bootstrap_servers=BOOT, value_serializer=lambda v: json.dumps(v).encode())
                for r in starts.to_dict("records"):
                    p.send(ALERT_TOPIC, value=r)
                p.flush(); p.close()
        n_start = sum(e["event"] == "start" for e in events)
        print(f"[{group}] batch {batch_id}: {len(cur)} gauges checked, {n_start} started, "
              f"{len(events) - n_start} ended, {len(state)} currently over", flush=True)
    return handle


queries = []
for group, length, slide, min_hours in RULES:
    queries.append(rolling(group, length, slide).writeStream
                   .outputMode("update")                                 # emit windows as they change
                   .foreachBatch(make_handler(group, min_hours))
                   .option("checkpointLocation", f"{OUT}/_checkpoint_{group}")
                   .trigger(processingTime="1 minute")
                   .start())
print("running: fish (7-day) and plant (30-day) queries. Ctrl+C to stop.", flush=True)
spark.streams.awaitAnyTermination()
