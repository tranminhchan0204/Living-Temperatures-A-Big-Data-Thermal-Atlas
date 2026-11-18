"""Fetch real daily water temperatures from USGS, compute 7- and 30-day means, send to Kafka."""
import json, os, requests, datetime as dt, pandas as pd
END = dt.date.today(); START = END - dt.timedelta(days=40)
from kafka import KafkaProducer

API   = "https://api.waterdata.usgs.gov/ogcapi/v1/collections/daily/items"
KEY   = open(os.path.expanduser("~/.usgs_key")).read().strip()
TOPIC = "gauge-readings-live"
BOXES = {"CONUS": "-125,24,-66,50", "Alaska": "-170,51,-129,72",
         "Hawaii": "-161,18,-154,23", "Puerto Rico": "-68,17,-65,19"}

sites = set(pd.read_parquet("gs://living-temps-226-data/us/gauge_thresholds", columns=["site_id"]).site_id)
print(len(sites), "gauges have thresholds", flush=True)

def fetch(bbox):
    url, rows = API, []
    params = {"parameter_code": "00010", "statistic_id": "00003", "datetime": f"{START}/{END}",
              "bbox": bbox, "limit": 10000, "f": "json"}
    while url:
        r = requests.get(url, params=params, headers={"X-Api-Key": KEY}, timeout=120)
        r.raise_for_status(); js = r.json()
        for f in js.get("features", []):
            p = f["properties"]
            rows.append((p.get("monitoring_location_id"), str(p.get("time"))[:10], p.get("value")))
        nxt = [l["href"] for l in js.get("links", []) if l.get("rel") == "next"]
        url, params = (nxt[0], None) if nxt and js.get("numberReturned") else (None, None)
    return rows

rows = []
for name, box in BOXES.items():
    got = fetch(box); rows += got
    print(f"{name}: {len(got):,} daily values", flush=True)

df = pd.DataFrame(rows, columns=["site_id", "date", "temp"])
df["temp"] = pd.to_numeric(df.temp, errors="coerce")
df["date"] = pd.to_datetime(df.date, errors="coerce")
df = df[df.site_id.isin(sites)].dropna()

msgs = []
for sid, g in df.groupby("site_id"):
    last = g.date.max()
    w7  = g[g.date > last - pd.Timedelta(days=7)].temp
    w30 = g[g.date > last - pd.Timedelta(days=30)].temp
    msgs.append({"site_id": sid, "date": last.strftime("%Y-%m-%d"),
                 "t7_mean_c": round(float(w7.mean()), 3),  "n_days_7": int(w7.count()),
                 "t30_mean_c": round(float(w30.mean()), 3), "n_days_30": int(w30.count())})

p = KafkaProducer(bootstrap_servers="localhost:9092", key_serializer=str.encode,
                  value_serializer=lambda v: json.dumps(v).encode())
for m in msgs:
    p.send(TOPIC, key=m["site_id"], value=m)
p.flush()
latest = max((m["date"] for m in msgs), default="n/a")
print(f"sent {len(msgs)} live readings to '{TOPIC}' (latest day {latest})", flush=True)
