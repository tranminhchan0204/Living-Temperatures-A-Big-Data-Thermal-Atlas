""" Hexagon map layer of matched sightings (H3 res 7 rolled up to MAP_RES).

Needs: matched_2km/ (step 4)
Output: results/map/hexagons_res{MAP_RES}.geojson (also kept in /tmp)
Usage: python 07_hexagon_layer.py [map_res]   # 4 = national view (default), 5 = state view
"""
import json, sys
import h3
from common import *


def hexagon(r):
    ring = [[lng, lat] for lat, lng in h3.cell_to_boundary(r.cell)]   # GeoJSON wants lon, lat
    return {"type": "Feature",
            "geometry": {"type": "Polygon", "coordinates": [ring + [ring[0]]]},
            "properties": {"cell": r.cell, "n_records": int(r.n_records), "n_species": int(r.n_species),
                           "n_gauges": int(r.n_gauges), "n_fish": int(r.n_fish), "n_plant": int(r.n_plant),
                           "mean_temp_c": round(float(r.mean_temp_c), 2),
                           "p95_temp_c": round(float(r.p95_temp_c), 2)}}


def main(map_res=4):
    spark = get_spark()
    require(matched_path(MAIN_KM))

    m = spark.read.parquet(matched_path(MAIN_KM)).select(
            "species", "group", "site_id", "temp_c", "lat", "lon").toPandas()
    m["cell7"] = [h3.latlng_to_cell(la, lo, H3_RES) for la, lo in zip(m.lat, m.lon)]
    m["cell"]  = [h3.cell_to_parent(c, map_res) for c in m.cell7]

    hexes = (m.groupby("cell")
              .agg(n_records=("species", "size"),
                   n_species=("species", "nunique"),
                   n_gauges=("site_id", "nunique"),
                   n_fish=("group", lambda x: int((x == "fish").sum())),
                   n_plant=("group", lambda x: int((x == "plant").sum())),
                   mean_temp_c=("temp_c", "mean"),
                   p95_temp_c=("temp_c", lambda x: float(np.percentile(x, 95))))
              .reset_index())

    hx = {"type": "FeatureCollection", "features": [hexagon(r) for r in hexes.itertuples()]}
    name = f"hexagons_res{map_res}.geojson"
    local = f"/tmp/{name}"
    with open(local, "w") as f:
        json.dump(hx, f)
    upload(local, f"{P['results']}/map/{name}")
    print(f"{len(hexes):,} hexagons at resolution {map_res} -> {P['results']}/map/{name} (local copy {local})")


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 4)
