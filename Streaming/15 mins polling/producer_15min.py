"""Near-real-time producer: USGS 15-minute water temperature -> Kafka.

Sends RAW timestamped readings (not pre-computed means) for the 814 threshold gauges.
Spark (stream_15min.py) computes the rolling means itself.

Usage (venv active, ~/.usgs_key present):
  python producer_15min.py test            # 1 small request to check the API and field names
  python producer_15min.py backfill 31     # once: last 31 days of history, so 7- and 30-day windows are full
  python producer_15min.py poll            # forever: newest reading per gauge every 15 minutes

Message:  {"site_id": "USGS-01018900", "ts": "2026-07-15T14:45:00Z", "temp_c": 20.8}
"""
import json, os, sys, time, datetime as dt
import requests, pandas as pd
from kafka import KafkaProducer

API   = "https://api.waterdata.usgs.gov/ogcapi/v1/collections"
KEY   = open(os.path.expanduser("~/.usgs_key")).read().strip()
TOPIC = "readings-15min"
STATE = os.path.expanduser("~/.producer_15min_state.json")     # last timestamp sent per gauge
POLL_SECONDS = 900


def log(*a):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), *a, flush=True)


def get_all(url, params):
    """GET every page of an OGC API response; waits and retries on rate limits."""
    rows = []
    while url:
        r = requests.get(url, params=params, headers={"X-Api-Key": KEY}, timeout=180)
        if r.status_code == 429:                                   # too many requests
            log("rate limited, waiting 60 s"); time.sleep(60); continue
        r.raise_for_status()
        js = r.json()
        rows += [f["properties"] for f in js.get("features", [])]
        nxt = [l["href"] for l in js.get("links", []) if l.get("rel") == "next"]
        url, params = (nxt[0], None) if nxt and js.get("numberReturned") else (None, None)
    return rows


def clean(props, sites):
    """Keep threshold gauges, parse the time to UTC, drop sensor errors."""
    out = []
    for p in props:
        sid, t, v = p.get("monitoring_location_id"), p.get("time"), p.get("value")
        if sid not in sites or t is None or v is None:
            continue
        try:
            v = float(v)
            ts = pd.Timestamp(t)
            ts = ts.tz_convert("UTC") if ts.tzinfo else ts.tz_localize("UTC")
        except (ValueError, TypeError):
            continue
        if -1.0 <= v <= 40.0:                                      # outside = sensor out of water, error codes
            out.append((sid, ts, v))
    return out


def load_state():
    try:
        return json.load(open(STATE))
    except (OSError, ValueError):
        return {}


def send(rows, state, producer):
    """Send readings in time order, skipping any already sent (same or older timestamp per gauge)."""
    n = 0
    for sid, ts, v in sorted(rows, key=lambda r: r[1]):            # global time order keeps the watermark happy
        iso = ts.strftime("%Y-%m-%dT%H:%M:%SZ")
        if state.get(sid, "") >= iso:                              # ISO strings sort like times
            continue
        producer.send(TOPIC, key=sid, value={"site_id": sid, "ts": iso, "temp_c": round(v, 2)})
        state[sid] = iso
        n += 1
    producer.flush()
    with open(STATE, "w") as f:
        json.dump(state, f)
    return n


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "poll"
    sites = set(pd.read_parquet("gs://living-temps-226-data/us/gauge_thresholds", columns=["site_id"]).site_id)
    log(len(sites), "threshold gauges")

    if mode == "test":                                             # one gauge, last 6 hours
        end = dt.datetime.now(dt.timezone.utc); start = end - dt.timedelta(hours=6)
        props = get_all(f"{API}/continuous/items", {"monitoring_location_id": "USGS-01018900", "parameter_code": "00010",
                        "datetime": f"{start:%Y-%m-%dT%H:%M:%SZ}/{end:%Y-%m-%dT%H:%M:%SZ}", "limit": 100, "f": "json"})
        log(f"continuous: {len(props)} readings; first: {props[0] if props else None}")
        latest = get_all(f"{API}/latest-continuous/items", {"parameter_code": "00010", "limit": 10000, "f": "json"})
        log(f"latest-continuous: {len(latest)} series, {len(clean(latest, sites))} usable threshold-gauge readings")
        return

    producer = KafkaProducer(bootstrap_servers="localhost:9092", key_serializer=str.encode,
                             value_serializer=lambda v: json.dumps(v).encode(), linger_ms=50)
    state = load_state()

    if mode == "backfill":                                         # history, so windows start full
        days = int(sys.argv[2]) if len(sys.argv) > 2 else 31
        end = dt.datetime.now(dt.timezone.utc); start = end - dt.timedelta(days=days)
        rows = []
        for i, sid in enumerate(sorted(sites), 1):                 # one request per gauge (no bbox needed)
            rows += clean(get_all(f"{API}/continuous/items", {"monitoring_location_id": sid, "parameter_code": "00010",
                          "datetime": f"{start:%Y-%m-%dT%H:%M:%SZ}/{end:%Y-%m-%dT%H:%M:%SZ}",
                          "limit": 10000, "f": "json"}), sites)
            if i % 50 == 0:
                log(f"backfill: {i}/{len(sites)} gauges, {len(rows):,} readings so far")
        log(f"backfill: sending {send(rows, state, producer):,} readings in time order")
        return

    while True:                                                    # poll forever
        t0 = time.time()
        try:
            rows = clean(get_all(f"{API}/latest-continuous/items", {"parameter_code": "00010", "limit": 10000, "f": "json"}), sites)
            log(f"poll: {len(rows)} threshold-gauge readings, {send(rows, state, producer)} new sent")
        except Exception as e:                                     # keep running through API hiccups
            log("poll failed, will retry:", e)
        time.sleep(max(60, POLL_SECONDS - (time.time() - t0)))


if __name__ == "__main__":
    main()
