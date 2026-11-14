"""Step 1. Check inputs and list the USGS years in the bucket (with % provisional days).

Output: results/usgs_years.csv
"""
from common import *


def main():
    spark = get_spark()
    require("temp_daily", "gauges", "gbif_raw")

    yr = (read_daily(spark).groupBy("year")
          .agg(F.count("*").alias("days"),
               F.round(F.avg((F.col("approval") != "Approved").cast("int")) * 100, 1).alias("pct_provisional"))
          .orderBy("year").toPandas())
    print(yr.to_string(index=False))
    save_csv(yr, "usgs_years.csv", index=False)


if __name__ == "__main__":
    main()
