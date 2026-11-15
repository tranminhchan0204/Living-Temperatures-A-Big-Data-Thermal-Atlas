import pandas as pd
GCS = "gs://living-temps-226-data/us"

a = pd.read_parquet(f"{GCS}/stream/alerts/")
g = pd.read_parquet(f"{GCS}/gauges.parquet", columns=["site_id", "lat", "lon", "state"])
a = a.merge(g, on="site_id", how="left")
a["day"] = pd.to_datetime(a["day"]).dt.strftime("%Y-%m-%d")

# 1) one row per alert gauge-day (for the time slider)
cols = ["site_id", "state", "lat", "lon", "day", "t7_mean_c", "threshold_c", "excess_c",
        "most_sensitive_species", "atlas_level"]
a[cols].round(2).to_csv(f"{GCS}/results/map/alerts.csv", index=False)

# 2) one row per gauge (for a static summary map)
s = (a.groupby(["site_id", "state", "lat", "lon", "most_sensitive_species", "threshold_c"])
       .agg(alert_days=("day", "nunique"), max_excess_c=("excess_c", "max"),
            first_alert=("day", "min"), last_alert=("day", "max")).reset_index())
s.round(2).to_csv(f"{GCS}/results/map/alerts_by_gauge.csv", index=False)

print(len(a), "alert rows ->", f"{GCS}/results/map/alerts.csv")
print(len(s), "gauges   ->", f"{GCS}/results/map/alerts_by_gauge.csv")
