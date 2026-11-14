""" Distance test and approved-only test on the warm limit (P95).

1. Does P95 change with the match distance (0.5, 1, 2 km)?
2. Does P95 change if sightings on provisional (unreviewed) USGS days are dropped?

Needs: atlas/ and results/atlas_2km.csv (step 6), matched_2km/ (step 4)
Output: results/robustness_distance_approval.csv
"""
from common import *


def main():
    spark = get_spark()
    require("atlas", matched_path(MAIN_KM))

    atlas_all = spark.read.parquet(P["atlas"]).toPandas()
    atlas = read_atlas_main()
    matched = read_matched(spark, MAIN_KM).cache()

    wide = (atlas_all[atlas_all.species.isin(atlas.species) & (atlas_all.atlas_level != "not enough data")]
            .pivot_table(index="species", columns="match_km", values="p95"))
    wide.columns = [f"p95_{c:g}km" for c in wide.columns]

    appr = (atlas_from(matched.where("approved"), "approved_only").toPandas()[["species", "n_records", "p95"]]
            .rename(columns={"n_records": "n_approved", "p95": "p95_approved_only"}))
    robust = wide.reset_index().merge(appr, on="species", how="left")
    robust["change_if_approved_only"] = (robust.p95_approved_only - robust[f"p95_{MAIN_KM:g}km"]).round(2)
    save_csv(robust, "robustness_distance_approval.csv", index=False)

    n_prov = matched.where("NOT approved").count()
    print(f"matched records on provisional days: {n_prov:,} of {matched.count():,}")
    print(robust.round(2).to_string(index=False))


if __name__ == "__main__":
    main()
