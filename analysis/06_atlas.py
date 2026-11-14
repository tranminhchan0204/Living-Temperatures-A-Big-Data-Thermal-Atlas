""" Species thermal atlas for each match distance.

Per species: records, gauges, states and exact P05 / P50 / P95 of water temperature.
Strict = 30 records at 5+ gauges. Preliminary = 10 records at 3+ gauges.

Needs: matched_*km/ (step 4)
Outputs: atlas/ (all distances, loaded into BigQuery), results/atlas_all.csv,
         results/atlas_2km.csv (strict + preliminary, used by later steps)
"""
from common import *


def main():
    spark = get_spark()
    require(*[matched_path(km) for km in DISTANCES])

    atl = None
    for km in DISTANCES:
        a_km = atlas_from(read_matched(spark, km), f"match_km={km:g}").withColumn("match_km", F.lit(km))
        atl = a_km if atl is None else atl.unionByName(a_km)
    atl.write.mode("overwrite").parquet(P["atlas"])

    atlas_all = spark.read.parquet(P["atlas"]).toPandas()
    save_csv(atlas_all, "atlas_all.csv", index=False)
    print(atlas_all.groupby(["match_km", "atlas_level"]).size().unstack(fill_value=0))

    atlas = (atlas_all[(atlas_all.match_km == MAIN_KM) & (atlas_all.atlas_level != "not enough data")]
             .sort_values(["atlas_level", "p95"], ascending=[False, False]))
    save_csv(atlas, "atlas_2km.csv", index=False)
    print(atlas.head(25).to_string(index=False))


if __name__ == "__main__":
    main()
