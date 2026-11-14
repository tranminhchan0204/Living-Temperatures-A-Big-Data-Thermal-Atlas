""" Lab check, suspicious records, alert thresholds for the stream.

- Lab CTmax: ThermoFresh rows with metric = ctmax and tol_type = upper, value in `tol`.
- Spearman correlation between field P95 and lab CTmax; gap = lab - field.
- Suspicious records: water warmer than the species' lab CTmax (their gauges are left out).
- Threshold per gauge: lowest P95 among strict / preliminary species seen there.

Needs: matched_2km/ (step 4), results/atlas_2km.csv (step 6)
Outputs: results/validation_lab.csv, results/suspicious_records.csv, gauge_thresholds/
"""
from scipy.stats import spearmanr
from common import *

LAB_URL = "https://raw.githubusercontent.com/hsbayat/ThermoFresh/refs/heads/main/data/thermtol_comb_final.csv"


def main():
    spark = get_spark()
    require(matched_path(MAIN_KM), f"{P['results']}/atlas_2km.csv")
    pdf = matched_pandas(spark)
    atlas = read_atlas_main()

    lab = pd.read_csv(P["lab"] if exists(P["lab"]) else LAB_URL, low_memory=False)
    ct = lab[(lab.metric == "ctmax") & (lab.tol_type == "upper")].copy()
    ct["tol"] = pd.to_numeric(ct["tol"], errors="coerce"); ct["species"] = ct["species"].astype(str).str.strip()
    ll = (ct.dropna(subset=["tol"]).groupby("species")
            .agg(lab_ctmax_c=("tol", "median"), n_tests=("tol", "size"), n_studies=("study_id", "nunique"))
            .reset_index())

    # ---- field vs lab ----
    obs = (pdf.groupby(["group", "species"]).temp_c
              .agg(n_records="size", p95=lambda x: np.percentile(x, 95), max_c="max").reset_index())
    v = obs.merge(ll, on="species"); v["gap_c"] = (v.lab_ctmax_c - v.p95).round(2)
    v["confidence"] = np.where(v.n_records >= 30, "strict", np.where(v.n_records >= 10, "preliminary", "low"))
    save_csv(v.sort_values("n_records", ascending=False).round(2), "validation_lab.csv", index=False)
    for k in [5, 10, 30]:
        s_ = v[v.n_records >= k]
        if len(s_) >= 5:
            rho, p = spearmanr(s_.p95, s_.lab_ctmax_c)
            print(f"species with >= {k} records: n = {len(s_)}, Spearman rho = {rho:.2f} "
                  f"(p = {p:.3f}), mean gap {s_.gap_c.mean():.1f} C")

    # ---- suspicious records ----
    sus = pdf.merge(ll[["species", "lab_ctmax_c"]], on="species")
    sus = sus[sus.temp_c > sus.lab_ctmax_c]
    save_csv(sus, "suspicious_records.csv", index=False)
    print(f"\n{len(sus)} suspicious records at {sus.site_id.nunique()} gauges")
    print(sus.head(10).to_string(index=False))

    # ---- thresholds for the stream ----
    th = (pdf[~pdf.site_id.isin(sus.site_id)].merge(atlas[["species", "p95", "atlas_level"]], on="species")
             .sort_values("p95").groupby("site_id").first().reset_index()[["site_id", "species", "p95", "atlas_level"]]
             .rename(columns={"species": "most_sensitive_species", "p95": "threshold_c"}))
    spark.createDataFrame(th).write.mode("overwrite").parquet(P["thresholds"])
    print(f"\n{len(th):,} gauges get an alert threshold")
    print(th.head().to_string(index=False))


if __name__ == "__main__":
    main()
