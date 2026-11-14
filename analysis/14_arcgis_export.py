""" GeoJSON layers for ArcGIS.

- gauges.geojson: every gauge + alert threshold + number of alert days
- hexagons.geojson: public (differentially private) hexagon layer, if it exists
- alerts.geojson: alerts as dated points (turn on "time" in ArcGIS)
- sightings.geojson: matched sightings at 2 km

Needs: gauges.parquet; optional gauge_thresholds/ (step 12), stream/alerts, public_layer
Output: results/map/*.geojson (local copies in /tmp)
"""
import json
import h3
from common import *


def read_or_empty(spark, path, cols=None):
    """Read a parquet folder from the bucket; return an empty table if it isn't there yet."""
    try:
        return spark.read.parquet(path).toPandas()
    except Exception:
        print(f"skipped {path.split('/')[-1]}: not found")
        return pd.DataFrame(columns=cols or [])


def clean(v):
    """Make numpy / pandas values JSON-safe."""
    if v is None or (isinstance(v, float) and np.isnan(v)) or v is pd.NaT: return None
    if isinstance(v, np.integer):  return int(v)
    if isinstance(v, np.floating): return None if np.isnan(v) else float(v)
    if isinstance(v, np.bool_):    return bool(v)
    if isinstance(v, pd.Timestamp) or hasattr(v, "isoformat"): return str(v)
    return v


def write_layer(name, obj):
    local = f"/tmp/{name}.geojson"
    with open(local, "w") as f:
        json.dump(obj, f)
    upload(local, f"{P['results']}/map/{name}.geojson")
    print(f"{name:9s} {len(obj['features']):>8,} features -> {P['results']}/map/{name}.geojson")


def main():
    spark = get_spark()
    require("gauges")

    # ---- 1. gauges + thresholds + alert days ----
    g = spark.read.parquet(P["gauges"]).toPandas()
    th = read_or_empty(spark, P["thresholds"], ["site_id", "most_sensitive_species", "threshold_c", "atlas_level"])
    alerts = read_or_empty(spark, f"{GCS}/stream/alerts")
    if len(alerts):
        alerts = alerts[~alerts.site_id.str.contains("_c")]
        al = alerts.groupby("site_id").day.nunique().rename("alert_days").reset_index()
    else:
        al = pd.DataFrame(columns=["site_id", "alert_days"])
    g = g.merge(th, on="site_id", how="left").merge(al, on="site_id", how="left")
    g["alert_days"] = pd.to_numeric(g.alert_days, errors="coerce").fillna(0).astype(int)

    def point(r):
        return {"type": "Feature", "geometry": {"type": "Point", "coordinates": [float(r.lon), float(r.lat)]},
                "properties": {k: clean(v) for k, v in r.drop(["lat", "lon"]).items()}}
    write_layer("gauges", {"type": "FeatureCollection", "features": [point(r) for _, r in g.iterrows()]})

    # ---- 2. public hexagon layer ----
    pub = read_or_empty(spark, f"{GCS}/public_layer", ["cell", "group", "dp_count"])
    def hexagon(r):
        ring = [[lng, lat] for lat, lng in h3.cell_to_boundary(r.cell)]
        return {"type": "Feature", "geometry": {"type": "Polygon", "coordinates": [ring + [ring[0]]]},
                "properties": {"cell": r.cell, "group": r.group, "dp_count": int(r.dp_count)}}
    write_layer("hexagons", {"type": "FeatureCollection", "features": [hexagon(r) for _, r in pub.iterrows()]})

    # ---- 3. alerts as dated points ----
    al_fc = {"type": "FeatureCollection", "features": []}
    if len(alerts):
        a = alerts.merge(g[["site_id", "lat", "lon", "state"]], on="site_id")
        al_fc["features"] = [
            {"type": "Feature", "geometry": {"type": "Point", "coordinates": [float(r.lon), float(r.lat)]},
             "properties": {"site_id": r.site_id, "day": str(r.day),
                            "t7_mean_c": float(r.t7_mean_c), "threshold_c": float(r.threshold_c),
                            "excess_c": round(float(r.t7_mean_c - r.threshold_c), 2),
                            "species": getattr(r, "most_sensitive_species", None), "state": r.state}}
            for r in a.itertuples()]
    write_layer("alerts", al_fc)

    # ---- 4. matched sightings ----
    if exists(matched_path(MAIN_KM)):
        m = spark.read.parquet(matched_path(MAIN_KM)).select(
                "species", "group", "family", "event_date", "site_id", "gauge_state",
                "dist_km", "temp_c", "lat", "lon").toPandas()
        feats = [{"type": "Feature",
                  "geometry": {"type": "Point", "coordinates": [float(r.lon), float(r.lat)]},
                  "properties": {"species": r.species, "group": r.group, "family": r.family,
                                 "date": str(r.event_date), "site_id": r.site_id, "state": r.gauge_state,
                                 "dist_km": round(float(r.dist_km), 2),
                                 "temp_c": None if pd.isna(r.temp_c) else round(float(r.temp_c), 2)}}
                 for r in m.itertuples()]
        write_layer("sightings", {"type": "FeatureCollection", "features": feats})


if __name__ == "__main__":
    main()
