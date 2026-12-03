# verify_sync.py - cloud-side checks via the ThingsBoard REST API (data loss + alarm delay).
# Usage: set TB_USER, TB_PASS (tenant login) then:
#   python verify_sync.py logs/run_summary_<RUN_ID>.json
# NOTE: written against the documented ThingsBoard REST API; confirm the first run manually
# (compare one device in the dashboard) before quoting numbers in the manuscript.
import csv, json, os, sqlite3, sys, urllib.parse, urllib.request

HOST = os.getenv("TB_REST", "https://eu.thingsboard.cloud")
ALARM_FOR_RULE = {"turbidity>50": "High Turbidity", "turbidity>200": "Gross Contamination",
                  "ph_out_of_range": "pH Out of Range", "tds>500": "High TDS",
                  "flow==0": "Supply Interruption"}          # must match Rooj's alarm type names


def call(path, token=None, body=None):
    req = urllib.request.Request(HOST + path, data=json.dumps(body).encode() if body else None,
                                 headers={"Content-Type": "application/json",
                                          **({"X-Authorization": f"Bearer {token}"} if token else {})})
    return json.load(urllib.request.urlopen(req))


summary_path = sys.argv[1]
S = json.load(open(summary_path)); run = S["run_id"]; base = summary_path.rsplit("run_summary_", 1)[0]
tok = call("/api/auth/login", body={"username": os.environ["TB_USER"], "password": os.environ["TB_PASS"]})["token"]

# --- data loss: rows in SQLite (synced) vs timestamps present in ThingsBoard ---
db = sqlite3.connect(os.getenv("DB_FILE", "water_buffer.db"))
tot_local = tot_cloud_missing = 0
dev_ids = {}
for node in S["generated_per_node"]:
    dev = call(f"/api/tenant/devices?deviceName={urllib.parse.quote(node)}", tok)["id"]["id"]
    dev_ids[node] = dev
    local = {r[0] for r in db.execute("SELECT ts FROM queue WHERE node_name=? AND synced=1", (node,))}
    lo, hi = min(local), max(local)
    q = f"/api/plugins/telemetry/DEVICE/{dev}/values/timeseries?keys=ph&startTs={lo}&endTs={hi}&limit=100000&agg=NONE&orderBy=ASC"
    cloud = {p["ts"] for p in call(q, tok).get("ph", [])}
    missing = local - cloud
    tot_local += len(local); tot_cloud_missing += len(missing)
    print(f"{node}: local synced {len(local)} | in ThingsBoard {len(local & cloud)} | missing {len(missing)}")
print(f"DATA LOSS (cloud-side): {tot_cloud_missing} rows of {tot_local} "
      f"({100 * tot_cloud_missing / max(tot_local, 1):.2f}%) | evicted before sync: {S['evicted_unsynced']}")

# --- alarm activation delay: first alarm of the right type created after each breach ---
delays = []
for e in csv.DictReader(open(f"{base}metrics_events_{run}.csv")):
    if e["event"] != "THRESHOLD_BREACH":
        continue
    node, rule, ts = e["detail"].split()[0], e["detail"].split()[1], int(e["detail"].split("reading_ts=")[1])
    alarms = call(f"/api/alarm/DEVICE/{dev_ids[node]}?pageSize=200&page=0&sortProperty=createdTime&sortOrder=ASC", tok)["data"]
    hit = [a for a in alarms if a["type"] == ALARM_FOR_RULE[rule] and a["createdTime"] >= ts - 2000]
    if hit:
        d = (hit[0]["createdTime"] - ts) / 1000
        delays.append(d); print(f"{node} {rule}: breach -> alarm {d:.2f}s ({hit[0]['severity']})")
    else:
        print(f"{node} {rule}: NO matching alarm found")
if delays:
    print(f"ALARM ACTIVATION DELAY: mean {sum(delays) / len(delays):.2f}s over {len(delays)} events"
          + ("" if len(delays) >= 10 else "  <-- need >= 10"))
