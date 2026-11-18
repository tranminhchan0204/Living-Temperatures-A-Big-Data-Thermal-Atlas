import json, time, pandas as pd
from kafka import KafkaProducer

SRC = "gs://living-temps-226-data/us/temp_rolling/year=2024/"
COLS = ["site_id", "date", "t7_mean_c", "n_days_7", "t30_mean_c", "n_days_30"]   # plants need the 30-day mean
df = pd.read_parquet(SRC, columns=COLS)
df = df.astype(object).where(df.notna(), None)          # NaN is not valid JSON: send null instead
df["date"] = pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d")
df = df[(df.date >= "2024-06-01") & (df.date <= "2024-09-30")].sort_values("date")
print(len(df), "readings over", df.date.nunique(), "days", flush=True)

p = KafkaProducer(bootstrap_servers="localhost:9092", key_serializer=str.encode,
                  value_serializer=lambda v: json.dumps(v).encode())
for d, day in df.groupby("date"):
    for r in day.to_dict("records"):
        p.send("gauge-readings", key=r["site_id"], value=r)
    p.flush()
    print(d, len(day), "readings sent", flush=True)
    time.sleep(10)                     # one simulated day every 10 s
print("replay finished", flush=True)
