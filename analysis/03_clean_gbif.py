"""Clean GBIF sightings.

U.S. only, species name, date and coordinates, location error <= 1 km,
a fish or plant family from our list, no exact repeats.

Outputs: gbif_clean/, results/step_counts_gbif.csv (first rows of the funnel table)
"""
from common import *


def main():
    spark = get_spark()
    require("gbif_raw")
    log = StepLog()

    raw = log("1. GBIF raw records", spark.read.parquet(P["gbif_raw"]))
    if "countrycode" in raw.columns:
        raw = raw.where(F.col("countrycode") == "US")

    gbif = (raw.select(F.col("gbifid").cast("long").alias("gbifid"),
                       F.col("specieskey").cast("long").alias("species_key"), "species", "family",
                       F.col("decimallatitude").cast("double").alias("lat"),
                       F.col("decimallongitude").cast("double").alias("lon"),
                       F.col("coordinateuncertaintyinmeters").cast("double").alias("coord_unc_m"),
                       F.to_date(F.substring(F.col("eventdate").cast("string"), 1, 10)).alias("event_date"),
                       "basisofrecord", F.col("stateprovince").alias("gbif_state"))
            .where(F.col("species").isNotNull() & (F.col("species") != ""))
            .where(F.col("event_date").isNotNull() & F.col("lat").isNotNull() & F.col("lon").isNotNull())
            .where(F.col("coord_unc_m").isNull() | (F.col("coord_unc_m") <= 1000))
            .withColumn("group", F.when(F.col("family").isin(FISH), "fish").when(F.col("family").isin(PLANTS), "plant"))
            .where(F.col("group").isNotNull())
            .dropDuplicates(["species", "lat", "lon", "event_date"]))
    gbif.write.mode("overwrite").parquet(P["gbif_clean"])

    gbif = log("2. GBIF after cleaning", spark.read.parquet(P["gbif_clean"]))
    gbif.groupBy("group").count().show()
    gbif.groupBy(F.year("event_date").alias("year")).count().orderBy("year").show(20)
    save_csv(log.frame(), "step_counts_gbif.csv", index=False)


if __name__ == "__main__":
    main()
