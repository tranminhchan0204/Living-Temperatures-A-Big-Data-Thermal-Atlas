""" How many records does a species need before its P95 is stable?

For each species with 15+ records: 200 random samples of 5, 10, 20, 30 records,
mean absolute distance of their P95 from the P95 of all records.

Needs: matched_2km/ (step 4)
Output: results/sample_size_test.csv
"""
from common import *


def main():
    spark = get_spark()
    require(matched_path(MAIN_KM))
    pdf = matched_pandas(spark)

    rng = np.random.default_rng(42); rows = []
    for (grp, sp), sub_ in pdf.groupby(["group", "species"]):
        vals = sub_.temp_c.to_numpy()
        if len(vals) < 15: continue
        full = np.percentile(vals, 95)
        for n in [5, 10, 20, 30]:
            if n < len(vals):
                est = [np.percentile(rng.choice(vals, n, replace=False), 95) for _ in range(200)]
                rows.append({"group": grp, "species": sp, "n": n, "abs_err": np.mean(np.abs(np.array(est) - full))})

    ss = (pd.DataFrame(rows).groupby(["group", "n"]).abs_err.agg(["mean", "max", "count"])
          .round(2).rename(columns={"count": "species"}))
    save_csv(ss, "sample_size_test.csv")
    print(ss)


if __name__ == "__main__":
    main()
