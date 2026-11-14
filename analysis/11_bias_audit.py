""" Bias audit by state.

Compares each state's share of gauges with its share of matched records
(by the gauge's state), then recomputes P95 with every state weighted equally.

Needs: matched_2km/ (step 4)
Outputs: results/bias_by_state.csv, results/reweighted_p95.csv
"""
from common import *


def wpct(x, w, q):
    i = np.argsort(x); x, w = x[i], w[i]
    return x[np.searchsorted(np.cumsum(w) / w.sum(), q)]


def main():
    spark = get_spark()
    require(matched_path(MAIN_KM))
    pdf = matched_pandas(spark)

    gs_ = read_gauges(spark).groupBy("state").count().toPandas().rename(columns={"count": "gauges"})
    ms_ = pdf.groupby("gauge_state").size().rename("matched").reset_index().rename(columns={"gauge_state": "state"})
    b = gs_.merge(ms_, on="state", how="left").fillna(0)
    b["gauges_share"] = (b.gauges / b.gauges.sum()).round(3)
    b["matched_share"] = (b.matched / b.matched.sum()).round(3)
    b = b.sort_values("matched", ascending=False)
    save_csv(b, "bias_by_state.csv", index=False)
    print("top 10 states by matched records:\n", b.head(10).to_string(index=False))
    print(f"top 3 states hold {b.matched_share.head(3).sum():.0%} of matched records")

    rw = []
    for sp, sub_ in pdf.groupby("species"):
        if len(sub_) < 30 or sub_.gauge_state.nunique() < 2: continue
        w_ = 1.0 / sub_.groupby("gauge_state").gauge_state.transform("size").to_numpy()
        rw.append({"species": sp, "n": len(sub_), "states": sub_.gauge_state.nunique(),
                   "p95": round(np.percentile(sub_.temp_c, 95), 2),
                   "p95_state_balanced": round(wpct(sub_.temp_c.to_numpy(), w_, 0.95), 2)})
    rw = pd.DataFrame(rw)
    if len(rw):
        rw["change_c"] = (rw.p95_state_balanced - rw.p95).round(2)
        save_csv(rw, "reweighted_p95.csv", index=False)
        print(rw.sort_values("change_c", key=abs, ascending=False).head(15).to_string(index=False))


if __name__ == "__main__":
    main()
