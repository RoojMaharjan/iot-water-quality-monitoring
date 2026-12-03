# analyze_metrics.py - turns one run's logs/ files into the Sec 8.4 metrics table + figures.
# Usage: python analyze_metrics.py logs/run_summary_<RUN_ID>.json
import csv, json, re, statistics, sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

summary_path = sys.argv[1]
run = json.load(open(summary_path))["run_id"]
S = json.load(open(summary_path))
base = summary_path.rsplit("run_summary_", 1)[0]
rd = lambda p: list(csv.DictReader(open(p))) if __import__("os").path.exists(p) else []
lat = [float(r["latency_ms"]) for r in rd(f"{base}metrics_latency_{run}.csv")]
flush = rd(f"{base}metrics_flush_{run}.csv")
events = rd(f"{base}metrics_events_{run}.csv")


def pct(v, p):
    v = sorted(v); k = (len(v) - 1) * p / 100; f = int(k)
    return v[f] + (v[min(f + 1, len(v) - 1)] - v[f]) * (k - f)


print(f"=== Metrics for run {run} ===")
if lat:
    print(f"End-to-end latency (generation -> broker PUBACK), n={len(lat)} live msgs [ms]: "
          f"mean {statistics.mean(lat):.1f} | median {statistics.median(lat):.1f} | "
          f"P95 {pct(lat, 95):.1f} | max {max(lat):.1f}"
          + ("" if len(lat) >= 200 else "   <-- need >= 200 messages"))
g, synced = S["generated_total"], S["live_acked"] + S["replayed"]
print(f"Message delivery ratio: {synced}/{g} = {100 * synced / g:.2f}% "
      f"(unsynced remaining {S['unsynced_remaining']}, evicted unsynced {S['evicted_unsynced']})")
if flush:
    rows = sum(int(r["batch_rows"]) for r in flush); secs = sum(float(r["publish_s"]) for r in flush)
    print(f"Buffer flush throughput: {rows} rows / {secs:.2f} s = {rows / secs:.1f} msg/s "
          f"(batch size {flush[0]['batch_size_cfg']}, {len(flush)} publishes)")
for e in events:
    if e["event"] == "BUFFER_DRAINED":
        print(f"Recovery time: {e['detail']}")
    if e["event"] == "OUTAGE_START":
        print(f"Outage started with {e['detail']}")
print(f"Local data loss (rows generated - rows synced): {g - synced} ({100 * (g - synced) / g:.2f}%) "
      "-> confirm cloud-side with verify_sync.py")

fig, ax = plt.subplots(1, 2, figsize=(10, 3.4))
if lat:
    ax[0].hist(lat, bins=30); ax[0].set(xlabel="latency (ms)", ylabel="messages", title="End-to-end latency")
t, d = [], []
for line in open(f"{base}telemetry_run_{run}.log", encoding="utf-8"):
    m = re.match(r"\[(\d\d):(\d\d):(\d\d)\].*WQ-Node-01 .*DB queue (\d+)", line)
    if m:
        h, mi, s, q = map(int, m.groups()); t.append(h * 3600 + mi * 60 + s); d.append(q)
if t:
    t0 = t[0]; ax[1].step([x - t0 for x in t], d, where="post")
    ax[1].set(xlabel="time (s)", ylabel="unsynced rows (all nodes at Node-01 cycle)", title="Buffer depth over time")
plt.tight_layout(); plt.savefig(f"{base}fig_metrics_{run}.png", dpi=200)
print(f"Figure saved: {base}fig_metrics_{run}.png")
