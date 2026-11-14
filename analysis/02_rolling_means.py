"""7-day and 30-day rolling water temperature for every gauge and day.

rangeBetween works on a day number, so it counts calendar days, not rows.
Missing days are not filled in; n_days_7 / n_days_30 count the real readings.

Output: temp_rolling/ (partitioned by year)
Run with --rebuild after new months were downloaded.
"""
import sys
from common import *


def main(rebuild=False):
    spark = get_spark()
    require("temp_daily")

    if rebuild or not exists(f"{P['rolling']}/_SUCCESS"):
        t0 = time.time()
        d = read_daily(spark).withColumn("dn", F.datediff("date", F.lit("1970-01-01")))
        w7  = Window.partitionBy("site_id").orderBy("dn").rangeBetween(-6, 0)
        w30 = Window.partitionBy("site_id").orderBy("dn").rangeBetween(-29, 0)
        r = (d.withColumn("t7_mean_c",  F.avg("temp_mean_c").over(w7))
              .withColumn("n_days_7",   F.count("temp_mean_c").over(w7))
              .withColumn("t30_mean_c", F.avg("temp_mean_c").over(w30))
              .withColumn("n_days_30",  F.count("temp_mean_c").over(w30))
              .withColumn("approved",   F.col("approval") == "Approved")
              .select("site_id", "date", "year", "temp_mean_c", "approved",
                      "t7_mean_c", "n_days_7", "t30_mean_c", "n_days_30"))
        r.write.mode("overwrite").partitionBy("year").parquet(P["rolling"])
        print(f"wrote temp_rolling in {time.time() - t0:.0f} s")
    else:
        print("temp_rolling already exists (use --rebuild to redo it)")

    rolling = spark.read.parquet(P["rolling"]).withColumn("date", F.to_date("date"))
    print(f"{rolling.count():,} rolling rows")
    rolling.where(F.col("site_id") == rolling.first().site_id).orderBy("date").show(8)


if __name__ == "__main__":
    main(rebuild="--rebuild" in sys.argv)
