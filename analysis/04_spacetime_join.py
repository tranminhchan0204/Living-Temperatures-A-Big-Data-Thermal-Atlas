"""Space-time join of sightings to surface-water gauges.

- H3 hexagons: list the neighbor cells of every gauge (thousands), join sightings on their own cell.
- Haversine distance, nearest gauge per sighting, for 0.5, 1 and 2 km.
- Temperature on the sighting day (fish: 7-day mean, needs 5 of 7 days;
  plants: 30-day mean, needs 20 of 30), then one record per species, gauge and week.

Needs: gbif_clean/ (step 3), temp_rolling/ (step 2)
Outputs: tmp_candidates/ (used by step 5), matched_0.5km/ _1km/ _2km/,
         results/step_counts.csv, results/h3_join_seconds.csv
"""
import h3
from common import *


def main():
    spark = get_spark()
    require("gbif_clean", "rolling", "gauges")
    log = StepLog()

    gbif = spark.read.parquet(P["gbif_clean"])
    rolling = spark.read.parquet(P["rolling"]).withColumn("date", F.to_date("date"))

    # ---- gauges and hexagons ----
    gauges = log("3. USGS surface-water gauges", read_gauges(spark))
    to_cell   = F.udf(lambda la, lo: h3.latlng_to_cell(la, lo, H3_RES), StringType())
    neighbors = F.udf(lambda c: list(h3.grid_disk(c, K_RING)), ArrayType(StringType()))
    g = (gauges.select("site_id", F.col("state").alias("gauge_state"),
                       F.col("lat").cast("double").alias("g_lat"), F.col("lon").cast("double").alias("g_lon"))
               .withColumn("cell", F.explode(neighbors(to_cell("g_lat", "g_lon")))))
    s = gbif.withColumn("cell", to_cell("lat", "lon"))
    print(f"gauge-hexagon rows: {g.count():,} "
          f"(each gauge covers {len(h3.grid_disk('87283082bffffff', K_RING))} hexagons)")

    # ---- candidate pairs and real distance ----
    t0 = time.time()
    a = (F.sin((F.radians("g_lat") - F.radians("lat")) / 2) ** 2
         + F.cos(F.radians("lat")) * F.cos(F.radians("g_lat")) * F.sin((F.radians("g_lon") - F.radians("lon")) / 2) ** 2)
    cand = (s.join(F.broadcast(g), "cell")
             .withColumn("dist_km", 2 * R_EARTH * F.asin(F.sqrt(a)))
             .where(F.col("dist_km") <= max(DISTANCES))
             .drop("cell").dropDuplicates(["gbifid", "site_id"]))
    cand.write.mode("overwrite").parquet(P["candidates"])
    cand = log("4. sighting-gauge pairs within 2 km", spark.read.parquet(P["candidates"])).cache()
    h3_secs = time.time() - t0
    print(f"H3 join: {h3_secs:.0f} s")
    save_csv(pd.DataFrame([{"h3_join_seconds": round(h3_secs, 1)}]), "h3_join_seconds.csv", index=False)

    w = Window.partitionBy("gbifid").orderBy("dist_km")
    nearest_all = cand.withColumn("rk", F.row_number().over(w)).where("rk = 1").drop("rk").cache()
    for km in DISTANCES:
        log("5. sightings with a gauge within", nearest_all.where(F.col("dist_km") <= km), km)

    # ---- temperature on the sighting day, thinning, save ----
    roll = rolling.select("site_id", "date", "approved", "t7_mean_c", "n_days_7", "t30_mean_c", "n_days_30")
    for km in DISTANCES:
        m = nearest_all.where(F.col("dist_km") <= km).join(
                roll, (nearest_all["site_id"] == roll["site_id"]) & (nearest_all["event_date"] == roll["date"])
            ).drop(roll["site_id"]).drop("date")
        m = log("6. with a temperature that day", m, km)
        m = (m.withColumn("temp_c", F.when(F.col("group") == "fish", F.col("t7_mean_c")).otherwise(F.col("t30_mean_c")))
              .where(((F.col("group") == "fish") & (F.col("n_days_7") >= 5)) |
                     ((F.col("group") == "plant") & (F.col("n_days_30") >= 20))))
        m = (m.withColumn("year", F.year("event_date")).withColumn("week", F.weekofyear("event_date"))
              .dropDuplicates(["species", "site_id", "year", "week"])
              .select("gbifid", "species_key", "species", "family", "group", "gauge_state", "basisofrecord",
                      "lat", "lon", "event_date", "site_id", "dist_km", "approved",
                      "t7_mean_c", "t30_mean_c", "temp_c", "year", "week"))
        m.write.mode("overwrite").parquet(matched_path(km))
        log("7. matched after thinning", spark.read.parquet(matched_path(km)), km)

    # ---- full funnel table (GBIF rows from step 3 + join rows from here) ----
    steps = log.frame()
    if exists(f"{P['results']}/step_counts_gbif.csv"):
        steps = pd.concat([read_csv("step_counts_gbif.csv"), steps], ignore_index=True)
    save_csv(steps, "step_counts.csv", index=False)
    print(steps.pivot_table(index="step", columns="match_km", values="rows", aggfunc="first"))


if __name__ == "__main__":
    main()
