""" LSH vs H3 (rubric: Locality Sensitive Hashing).

H3 pairs from step 4 are the truth. Spark's random-projection LSH on unit-sphere
(x, y, z) vectors is run with 1, 2 and 4 hash tables; recall = share of true pairs found.
2 km on the Earth = straight-line distance 2 sin(2 / 2R) on the unit sphere.

Needs: gbif_clean/, tmp_candidates/ and results/h3_join_seconds.csv (step 4)
Output: results/lsh_vs_h3.csv
"""
from pyspark.ml.feature import BucketedRandomProjectionLSH
from pyspark.ml.linalg import Vectors, VectorUDT
from common import *


def main():
    spark = get_spark()
    require("gbif_clean", "candidates")

    gbif = spark.read.parquet(P["gbif_clean"])
    gauges = read_gauges(spark)
    cand = spark.read.parquet(P["candidates"])
    h3_secs = float(read_csv("h3_join_seconds.csv").h3_join_seconds[0])

    thresh = 2 * math.sin(2.0 / (2 * R_EARTH))
    vec = F.udf(lambda la, lo: Vectors.dense([math.cos(math.radians(la)) * math.cos(math.radians(lo)),
                                              math.cos(math.radians(la)) * math.sin(math.radians(lo)),
                                              math.sin(math.radians(la))]), VectorUDT())
    sv = gbif.select("gbifid", vec("lat", "lon").alias("features")).cache()
    gv = gauges.select("site_id", vec("lat", "lon").alias("features")).cache()
    n_s, n_g = sv.count(), gv.count()
    truth = cand.where("dist_km <= 2").select("gbifid", "site_id").cache(); n_truth = truth.count()

    rows = [{"method": "brute force (not run)", "tables": None, "seconds": None,
             "pairs_compared": n_s * n_g, "pairs_found": n_truth, "recall": 1.0},
            {"method": "H3 hexagons", "tables": None, "seconds": round(h3_secs, 1),
             "pairs_compared": None, "pairs_found": n_truth, "recall": 1.0}]
    for tables in [1, 2, 4]:
        model = BucketedRandomProjectionLSH(inputCol="features", outputCol="h", bucketLength=4 * thresh,
                                            numHashTables=tables, seed=42).fit(gv)
        t0 = time.time()
        found = (model.approxSimilarityJoin(sv, gv, thresh)
                      .select(F.col("datasetA.gbifid").alias("gbifid"),
                              F.col("datasetB.site_id").alias("site_id"))).cache()
        n_found = found.count(); secs = time.time() - t0
        hit = found.join(truth, ["gbifid", "site_id"]).count()
        rows.append({"method": "LSH random projection", "tables": tables, "seconds": round(secs, 1),
                     "pairs_compared": None, "pairs_found": n_found, "recall": round(hit / max(1, n_truth), 4)})
        found.unpersist()

    lsh = pd.DataFrame(rows); save_csv(lsh, "lsh_vs_h3.csv", index=False)
    print(lsh.to_string(index=False))


if __name__ == "__main__":
    main()
