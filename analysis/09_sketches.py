""" Sketches vs exact percentiles of each gauge's daily temperatures.

- Exact (rank): value at rank ceil(p x n) per gauge.
- percentile_approx at accuracy 10 / 100 / 1000 / 10000.
- t-digest (Python, merged per partition) on a random sample of TDIGEST_GAUGES gauges.

Needs: temp_daily/ only (independent of the join)
Output: results/sketch_vs_exact.csv
"""
from tdigest import TDigest
from common import *

PCTS = [0.05, 0.5, 0.95]
TDIGEST_GAUGES = 300


def exact_rank(df):
    wr = Window.partitionBy("site_id").orderBy("t")
    r = df.withColumn("rn", F.row_number().over(wr)).withColumn("n", F.count("*").over(Window.partitionBy("site_id")))
    return r.groupBy("site_id").agg(*[F.min(F.when(F.col("rn") >= F.ceil(F.col("n") * p), F.col("t")))
                                       .alias(f"e{int(p*100):02d}") for p in PCTS])


def main():
    spark = get_spark()
    require("temp_daily")

    temps = (read_daily(spark).select("site_id", F.col("temp_mean_c").cast("double").alias("t"))
             .where("t IS NOT NULL").cache())
    n_rows, n_sites = temps.count(), temps.select("site_id").distinct().count()
    print(f"{n_rows:,} readings from {n_sites:,} gauges")

    t0 = time.time(); exact = exact_rank(temps).toPandas(); t_exact = time.time() - t0

    def score(est, method, setting, secs, memory=None):
        c = exact.merge(est, on="site_id")
        return {"method": method, "setting": setting, "gauges": len(c), "seconds": round(secs, 1),
                "memory_per_gauge": memory,
                **{f"mae_p{int(p*100):02d}": round((c[f"e{int(p*100):02d}"] - c[f"a{i}"]).abs().mean(), 3)
                   for i, p in enumerate(PCTS)}}

    rows = [{"method": "exact (sort)", "setting": "", "gauges": len(exact), "seconds": round(t_exact, 1),
             "memory_per_gauge": round(n_rows / n_sites), "mae_p05": 0, "mae_p50": 0, "mae_p95": 0}]

    for acc in [10, 100, 1000, 10000]:
        t0 = time.time()
        ap = (temps.groupBy("site_id").agg(F.expr(f"percentile_approx(t, array(0.05, 0.5, 0.95), {acc})").alias("q"))
                   .select("site_id", *[F.col("q")[i].alias(f"a{i}") for i in range(3)])).toPandas()
        rows.append(score(ap, "percentile_approx", str(acc), time.time() - t0))

    sample_ids = [r.site_id for r in temps.select("site_id").distinct().orderBy(F.rand(42))
                                           .limit(TDIGEST_GAUGES).collect()]
    sub = temps.where(F.col("site_id").isin(sample_ids))
    for delta in [0.1, 0.05, 0.01]:
        def create(x, d=delta): dg = TDigest(delta=d); dg.update(x); return dg
        def add(dg, x): dg.update(x); return dg
        t0 = time.time()
        dig = sub.rdd.map(lambda r: (r[0], r[1])).combineByKey(create, add, lambda a, b: a + b).collect()
        est = pd.DataFrame([{"site_id": s_, "a0": d_.percentile(5), "a1": d_.percentile(50),
                             "a2": d_.percentile(95), "c": len(d_.C)} for s_, d_ in dig])
        rows.append(score(est, "t-digest", str(delta), time.time() - t0, round(est.c.mean())))

    sketch = pd.DataFrame(rows); save_csv(sketch, "sketch_vs_exact.csv", index=False)
    print(sketch.to_string(index=False))


if __name__ == "__main__":
    main()
