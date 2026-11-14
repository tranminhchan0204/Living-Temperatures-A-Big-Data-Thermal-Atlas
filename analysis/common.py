"""Shared setup for every task script: sign-in, Spark, paths, settings, helpers.

Every script does `from common import *`. Nothing here runs a job; it only
connects to the bucket and starts (or reuses) one Spark session.

Sign-in:
  - In Colab, run `from google.colab import auth; auth.authenticate_user()` once
    in a notebook cell, then call the scripts with `!python 04_join.py`.
  - Elsewhere, run `gcloud auth application-default login` or set
    GOOGLE_APPLICATION_CREDENTIALS to a service-account key file.
"""
import math, os, time
import numpy as np, pandas as pd
import gcsfs
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StringType, ArrayType

# ---------- project and bucket ----------
PROJECT = os.environ.get("LT_PROJECT", "living-temps-226")
BUCKET  = os.environ.get("LT_BUCKET",  "living-temps-226-data")
JAR     = os.environ.get("LT_GCS_JAR", "/content/jars/gcs-connector-hadoop3-2.2.22-shaded.jar")

try:                                   # only works inside a Colab kernel
    from google.colab import auth as _auth
    _auth.authenticate_user()
except Exception:
    pass                               # script run: uses application-default credentials

fs = gcsfs.GCSFileSystem(project=PROJECT)

# ---------- paths ----------
GCS = f"gs://{BUCKET}/us"
P = {   # inputs (made by the GBIF and USGS notebooks)
     "temp_daily": f"{GCS}/temp_daily",
     "gauges":     f"{GCS}/gauges.parquet",
     "gbif_raw":   f"{GCS}/gbifData/gbif_raw",
     "lab":        f"{GCS}/bayat_thermtol_comb_final.csv",
     # outputs (made by these scripts)
     "rolling":    f"{GCS}/temp_rolling",
     "gbif_clean": f"{GCS}/gbif_clean",
     "candidates": f"{GCS}/tmp_candidates",
     "matched":    f"{GCS}/matched",            # + _0.5km, _1km, _2km
     "atlas":      f"{GCS}/atlas",
     "thresholds": f"{GCS}/gauge_thresholds",
     "results":    f"{GCS}/results",
     "figures":    f"{GCS}/figures"}

# ---------- settings ----------
DISTANCES = [0.5, 1.0, 2.0]          # km, the last one is the main result
MAIN_KM   = 2.0
H3_RES    = 7                        # hexagons about 1.2 to 1.4 km across
K_RING    = math.ceil(max(DISTANCES)) + 1
R_EARTH   = 6371.0
STRICT, PRELIM = (30, 5), (10, 3)    # (records, gauges) for atlas levels
FISH   = ["Salmonidae","Centrarchidae","Ictaluridae","Esocidae","Percidae",
          "Catostomidae","Leuciscidae","Cyprinidae","Cottidae"]
PLANTS = ["Hydrocharitaceae","Haloragaceae","Potamogetonaceae",
          "Pontederiaceae","Nymphaeaceae","Ceratophyllaceae"]


# ---------- Spark ----------
def get_spark():
    """Start Spark with the GCS connector, or return the session already running."""
    spark = (SparkSession.builder.appName("living-temps-us")
             .config("spark.jars", JAR)
             .config("spark.hadoop.fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
             .config("spark.hadoop.fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS")
             .config("spark.hadoop.fs.gs.project.id", PROJECT)
             .config("spark.hadoop.google.cloud.auth.service.account.enable", "true")
             .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
             .config("spark.driver.memory", "10g")
             .config("spark.sql.shuffle.partitions", "64")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# ---------- bucket helpers ----------
def exists(path):
    return fs.exists(path.replace("gs://", ""))

def require(*keys_or_paths):
    """Stop with a clear message if an earlier step's output is missing."""
    missing = [k for k in keys_or_paths if not exists(P.get(k, k))]
    if missing:
        raise SystemExit(f"missing: {missing}. Run the earlier step(s) first.")

def save_csv(df, name, **kw):
    df.to_csv(f"{P['results']}/{name}", **kw)

def read_csv(name, **kw):
    return pd.read_csv(f"{P['results']}/{name}", **kw)

def save_fig(name):
    import matplotlib.pyplot as plt
    tmp = f"/tmp/{name}"; plt.savefig(tmp, dpi=200)
    fs.put(tmp, f"{P['figures']}/{name}".replace("gs://", ""))

def upload(local_path, bucket_path):
    fs.put(local_path, bucket_path.replace("gs://", ""))


# ---------- row-count log (funnel table) ----------
class StepLog:
    def __init__(self): self.rows = []
    def __call__(self, step, df, km=None):
        n = df.count(); self.rows.append({"step": step, "match_km": km, "rows": n})
        print(f"{step:46s} {'' if km is None else str(km) + ' km':>7s} {n:>12,}")
        return df
    def frame(self): return pd.DataFrame(self.rows)


# ---------- shared readers ----------
def read_daily(spark):
    return spark.read.parquet(P["temp_daily"]).withColumn("date", F.to_date("date"))

def read_gauges(spark, surface_only=True):
    g = spark.read.parquet(P["gauges"])
    return g.where("surface_water") if surface_only else g

def matched_path(km):
    return f"{P['matched']}_{km:g}km"

def read_matched(spark, km=MAIN_KM):
    return spark.read.parquet(matched_path(km)).where(F.col("temp_c").isNotNull())

def matched_pandas(spark, km=MAIN_KM):
    return read_matched(spark, km).select("group", "species", "gauge_state", "site_id", "event_date",
                                          "dist_km", "temp_c", "approved").toPandas()

def atlas_from(df, label):
    """Per-species record counts and exact P05 / P50 / P95 of water temperature."""
    return (df.groupBy("group", "species")
              .agg(F.count("*").alias("n_records"), F.countDistinct("site_id").alias("n_gauges"),
                   F.countDistinct("gauge_state").alias("n_states"),
                   F.expr("percentile(temp_c, array(0.05, 0.5, 0.95))").alias("p"))
              .select("group", "species", "n_records", "n_gauges", "n_states",
                      F.round(F.col("p")[0], 2).alias("p05"), F.round(F.col("p")[1], 2).alias("p50"),
                      F.round(F.col("p")[2], 2).alias("p95"))
              .withColumn("atlas_level",
                          F.when((F.col("n_records") >= STRICT[0]) & (F.col("n_gauges") >= STRICT[1]), "strict")
                           .when((F.col("n_records") >= PRELIM[0]) & (F.col("n_gauges") >= PRELIM[1]), "preliminary")
                           .otherwise("not enough data"))
              .withColumn("version", F.lit(label)))

def read_atlas_main():
    """The 2 km atlas (strict + preliminary species), as saved by 06_atlas.py."""
    return read_csv("atlas_2km.csv")
