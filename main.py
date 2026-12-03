# main.py
# Virtual ESP32-S3 edge node: scripted scenarios, SQLite store-and-forward, MQTT/TLS QoS 1
# publisher with batched chronological replay, exponential reconnect backoff,
# state-transition logging and metrics capture (latency, flush, events, run summary).
#
# Usage:
#   python main.py                       # interactive keys: 1 2 3 o r
#   python main.py --scenario demo       # scripted, repeatable demonstration timeline
#   python main.py --scenario alarms     # 12 intrusions for the alarm-delay metric
#   python main.py --scenario outage --batch-size 5   # flush / batch-size sweeps
import argparse
import csv
import json
import os
import ssl
import threading
import time
from datetime import datetime

import paho.mqtt.client as mqtt

import config
import database as db
from simulator import WaterQualitySimulator

RUN_ID = datetime.now().strftime("%Y%m%d_%H%M%S")
os.makedirs("logs", exist_ok=True)
LOG_FILE = f"logs/telemetry_run_{RUN_ID}.log"
LATENCY_CSV = f"logs/metrics_latency_{RUN_ID}.csv"   # live messages: generation -> PUBACK
FLUSH_CSV = f"logs/metrics_flush_{RUN_ID}.csv"       # one row per replay publish
EVENT_CSV = f"logs/metrics_events_{RUN_ID}.csv"      # state transitions + threshold breaches
SUMMARY_JSON = f"logs/run_summary_{RUN_ID}.json"

_log_lock = threading.Lock()
outage = threading.Event()        # set => simulated broker/network outage
stop = threading.Event()
wake = threading.Event()          # wakes the main loop early (e.g. connectivity restored)
auth_failed = set()
node_state = {}                   # node -> "ONLINE"/"OFFLINE" (for transition logging)
breach_seen = {}                  # (node, rule) -> True while above threshold (breach logging)
stats = {"generated": {}, "live_acked": 0, "replayed": 0, "evicted_synced": 0,
         "evicted_unsynced": 0, "outages": []}
restore_ms = None                 # when connectivity was restored (for recovery time)
replayed_since_restore = 0


def now_ms():
    return int(time.time() * 1000)


def log(text):
    with _log_lock:
        print(text, flush=True)
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(text + "\n")


def csv_row(path, header, row):
    with _log_lock:
        new = not os.path.exists(path)
        with open(path, "a", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            if new:
                w.writerow(header)
            w.writerow(row)


def event(name, detail=""):
    csv_row(EVENT_CSV, ["epoch_ms", "iso_time", "event", "detail"],
            [now_ms(), datetime.now().isoformat(timespec="milliseconds"), name, detail])


def set_state(node, new, why=""):
    if node_state.get(node) != new:
        log(f"[STATE] {node}: {node_state.get(node, 'INIT')} -> {new} {why}".rstrip())
        event("STATE", f"{node} -> {new} {why}".strip())
        node_state[node] = new


# ---------------------------------------------------------------- MQTT
def create_client(node, token):
    c = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
                    client_id=f"{node}_edge_sim", protocol=mqtt.MQTTv311)
    c.username_pw_set(username=token, password="")
    if config.USE_TLS:
        c.tls_set(cert_reqs=ssl.CERT_REQUIRED, tls_version=ssl.PROTOCOL_TLS)
    # paho performs exponential backoff between reconnect attempts: min, 2x, 4x ... max
    c.reconnect_delay_set(min_delay=config.BACKOFF_MIN_SEC, max_delay=config.BACKOFF_MAX_SEC)

    def on_connect(cl, ud, flags, rc, props):
        text = str(rc).lower()
        if rc == 0:
            log(f"[CONNECTED] {node} -> {config.THINGSBOARD_HOST}:{config.THINGSBOARD_PORT} "
                f"({'TLS' if config.USE_TLS else 'PLAINTEXT dev'})")
            event("CONNECTED", node)
        elif "not authorized" in text or "bad user" in text or "bad username" in text:
            auth_failed.add(node)   # credentials problem: retrying will not help
            log(f"[AUTH FAILURE] {node}: access token rejected by broker ({rc}) - check token, not network")
            event("AUTH_FAILURE", node)
            cl.disconnect()
        else:
            log(f"[NETWORK FAILURE] {node}: broker unreachable/refused ({rc}) - will retry with backoff")
            event("NETWORK_FAILURE", f"{node} {rc}")

    def on_disconnect(cl, ud, flags, rc, props):
        if not outage.is_set() and not stop.is_set():
            log(f"[DISCONNECTED] {node} (reason={rc}) - readings keep buffering to SQLite")
        event("DISCONNECTED", f"{node} {rc}")

    c.on_connect, c.on_disconnect = on_connect, on_disconnect
    return c


def start_client(c):
    c.connect_async(config.THINGSBOARD_HOST, config.THINGSBOARD_PORT, keepalive=30)
    c.loop_start()


def stop_client(c):
    c.disconnect()
    c.loop_stop()


def publish_rows(client, rows):
    """QoS 1 publish of 1..N stored rows; True only after the broker PUBACK."""
    if outage.is_set() or not client.is_connected():
        return False
    bodies = [json.loads(r[3]) for r in rows]
    body = bodies[0] if len(bodies) == 1 else bodies     # object form (live) / array form (replay)
    try:
        info = client.publish(config.TELEMETRY_TOPIC, json.dumps(body), qos=1)
        info.wait_for_publish(timeout=config.PUBACK_TIMEOUT_SEC)
        return info.rc == 0 and info.is_published()
    except Exception:
        return False


def flush_node(node, client):
    """Drain this node's backlog oldest-first in batches until empty or a publish fails."""
    global replayed_since_restore
    backlog = db.count_unsynced(node)
    if backlog == 0:
        return
    live = backlog == 1
    if not live:
        log(f"[REPLAY START] {node}: {backlog} buffered rows, batch size {config.BATCH_SIZE}")
        event("REPLAY_START", f"{node} rows={backlog} batch={config.BATCH_SIZE}")
    t0, sent, batches = time.time(), 0, 0
    while True:
        rows = db.get_unsynced(node, config.BATCH_SIZE)
        if not rows:
            break
        tb = time.time()
        if not publish_rows(client, rows):
            log(f"[REPLAY PAUSED] {node}: publish failed, {db.count_unsynced(node)} rows stay in SQLite")
            event("REPLAY_PAUSED", node)
            break
        ack = now_ms()
        db.mark_synced([r[0] for r in rows], ack)
        sent += len(rows)
        batches += 1
        if live:
            stats["live_acked"] += 1
            csv_row(LATENCY_CSV, ["node", "gen_ts_ms", "puback_ms", "latency_ms"],
                    [node, rows[0][2], ack, ack - rows[0][2]])
        else:
            stats["replayed"] += len(rows)
            replayed_since_restore += len(rows)
            log(f"[REPLAYED] {node} batch {batches}: {len(rows)} rows "
                f"(ts {rows[0][2]}..{rows[-1][2]}) | {sent}/{backlog} | "
                f"remaining {db.count_unsynced(node)}")
            csv_row(FLUSH_CSV, ["node", "batch_rows", "publish_s", "batch_size_cfg"],
                    [node, len(rows), round(time.time() - tb, 4), config.BATCH_SIZE])
            time.sleep(0.25)  # pace replay batches to stay within ThingsBoard Cloud rate limits
    if not live and sent:
        dur = time.time() - t0
        log(f"[REPLAY DONE] {node}: {sent} rows in {batches} batches, {dur:.2f}s "
            f"({sent / dur:.1f} rows/s)")
        event("REPLAY_DONE", f"{node} rows={sent} batches={batches} seconds={dur:.3f}")


# ---------------------------------------------------------------- scenario / outage control
def apply_action(action, sim, clients):
    global restore_ms, replayed_since_restore
    kind, *args = action.split(":")
    if kind == "intrusion":
        node, peak = args[0], float(args[1]) if len(args) > 1 else 300.0
        sim.trigger_intrusion(node, peak_ntu=peak)
        log(f">>> [SCENARIO] Silt/sewage intrusion on {node} (peak {peak:.0f} NTU)")
        event("SCENARIO_INTRUSION", f"{node} peak={peak:.0f}")
    elif kind == "supply":
        node = args[0]
        state = sim.toggle_supply_interruption(node)
        log(f">>> [SCENARIO] {node} supply {'INTERRUPTED (0 L/min)' if state else 'RESTORED'}")
        event("SCENARIO_SUPPLY", f"{node} interrupted={state}")
    elif kind == "outage_on" and not outage.is_set():
        outage.set()
        stats["outages"].append({"start_ms": now_ms()})
        log(">>> [OUTAGE] Broker link severed - dropping MQTT sessions, buffering to SQLite")
        event("OUTAGE_START", f"unsynced={db.count_unsynced()}")
        for c in clients.values():
            stop_client(c)
    elif kind == "outage_off" and outage.is_set():
        restore_ms = now_ms()
        replayed_since_restore = 0
        if stats["outages"]:
            stats["outages"][-1]["end_ms"] = restore_ms
        log(f">>> [RESTORED] Connectivity back - reconnecting (backoff {config.BACKOFF_MIN_SEC}-"
            f"{config.BACKOFF_MAX_SEC}s); {db.count_unsynced()} rows queued")
        event("OUTAGE_END", f"unsynced={db.count_unsynced()}")
        outage.clear()
        for n, c in clients.items():
            if n not in auth_failed:
                start_client(c)
        wake.set()
    elif kind == "reset":
        sim.reset_all()
        log(">>> [SCENARIO] All nodes reset to baseline")
        event("SCENARIO_RESET")
    elif kind == "end":
        log(">>> [SCENARIO] Timeline finished - shutting down")
        stop.set()
        wake.set()


def keyboard_controller(sim, clients):
    keymap = {"1": "intrusion:WQ-Node-01:280", "2": "intrusion:WQ-Node-02:450",
              "3": "supply:WQ-Node-03", "r": "reset"}
    print("\n=== INTERACTIVE CONTROLS ===\n  1 intrusion Node-01 | 2 gross contamination Node-02 | "
          "3 toggle supply loss Node-03\n  o toggle network outage | r reset | q quit\n")
    try:
        while not stop.is_set():
            cmd = input().strip().lower()
            if cmd == "o":
                apply_action("outage_off" if outage.is_set() else "outage_on", sim, clients)
            elif cmd == "q":
                apply_action("end", sim, clients)
            elif cmd in keymap:
                apply_action(keymap[cmd], sim, clients)
    except EOFError:
        pass


def scenario_runner(timeline, sim, clients, t_start):
    for at, action in sorted(timeline):
        while time.time() - t_start < at:
            if stop.is_set():
                return
            time.sleep(0.2)
        apply_action(action, sim, clients)


# ---------------------------------------------------------------- main loop
def log_breaches(node, v, ts):
    """Record the first reading that crosses each alarm threshold (ground truth for alarm delay)."""
    rules = {"turbidity>50": v["turbidity_ntu"] > 50, "turbidity>200": v["turbidity_ntu"] > 200,
             "ph_out_of_range": v["ph"] < 6.5 or v["ph"] > 8.5, "tds>500": v["tds_ppm"] > 500,
             "flow==0": v["flow_lpm"] == 0}
    for rule, hit in rules.items():
        key = (node, rule)
        if hit and not breach_seen.get(key):
            breach_seen[key] = True
            event("THRESHOLD_BREACH", f"{node} {rule} reading_ts={ts}")
        elif not hit:
            breach_seen[key] = False


def write_summary():
    summary = {"run_id": RUN_ID, "batch_size": config.BATCH_SIZE, "buffer_max_rows": config.BUFFER_MAX_ROWS,
               "generated_total": sum(stats["generated"].values()), "generated_per_node": stats["generated"],
               "live_acked": stats["live_acked"], "replayed": stats["replayed"],
               "evicted_synced": stats["evicted_synced"], "evicted_unsynced": stats["evicted_unsynced"],
               "unsynced_remaining": db.count_unsynced(), "outages": stats["outages"]}
    with open(SUMMARY_JSON, "w") as f:
        json.dump(summary, f, indent=2)
    log(f"[SUMMARY] {json.dumps({k: v for k, v in summary.items() if k != 'outages'})}")


def main():
    global restore_ms
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", choices=sorted(config.SCENARIOS))
    ap.add_argument("--batch-size", type=int)
    ap.add_argument("--interval", type=float)
    args = ap.parse_args()
    if args.batch_size:
        config.BATCH_SIZE = args.batch_size
    if args.interval:
        config.PUBLISH_INTERVAL_SEC = args.interval

    db.init_db()
    sim = WaterQualitySimulator()
    clients = {n: create_client(n, i["token"]) for n, i in config.NODES.items()}
    log(f"Starting Water Quality Edge Simulator | run {RUN_ID} | scenario={args.scenario or 'interactive'} "
        f"| batch={config.BATCH_SIZE} | buffer cap={config.BUFFER_MAX_ROWS} rows")
    for c in clients.values():
        start_client(c)
    deadline = time.time() + config.RECONNECT_WAIT_SEC
    while time.time() < deadline and not all(c.is_connected() for c in clients.values()):
        time.sleep(0.2)

    t_start = time.time()
    if args.scenario:
        threading.Thread(target=scenario_runner, daemon=True,
                         args=(config.SCENARIOS[args.scenario], sim, clients, t_start)).start()
    else:
        threading.Thread(target=keyboard_controller, args=(sim, clients), daemon=True).start()

    try:
        while not stop.is_set():
            # 1. acquire + persist FIRST (database is the source of truth)
            for node in clients:
                payload = sim.generate_payload(node)
                v = payload["values"]
                v["buffer_depth"] = db.count_unsynced() + 1
                _, ev_s, ev_u = db.save_reading(node, payload["ts"], json.dumps(payload))
                stats["generated"][node] = stats["generated"].get(node, 0) + 1
                stats["evicted_synced"] += ev_s
                stats["evicted_unsynced"] += ev_u
                if ev_s or ev_u:
                    log(f"[EVICT] buffer full ({config.BUFFER_MAX_ROWS}): dropped {ev_s} synced + "
                        f"{ev_u} UNSYNCED oldest rows")
                    event("EVICT", f"synced={ev_s} unsynced={ev_u}")
                log_breaches(node, v, payload["ts"])
                log(f"[{datetime.now().strftime('%H:%M:%S')}] [{node_state.get(node, 'INIT'):7}] {node} | "
                    f"pH {v['ph']:.2f} | Turb {v['turbidity_ntu']:.1f} NTU | TDS {v['tds_ppm']} ppm | "
                    f"T {v['water_temp_c']:.1f}C | Flow {v['flow_lpm']:.1f} L/min | "
                    f"DB queue {db.count_unsynced()}")

            # 2. after a restore give the reconnect (with backoff) a moment to complete
            if restore_ms is not None:
                end = time.time() + config.RECONNECT_WAIT_SEC
                while time.time() < end and not all(
                        c.is_connected() for n, c in clients.items() if n not in auth_failed):
                    time.sleep(0.1)

            # 3. publish / drain chronologically, node by node
            for node, c in clients.items():
                if outage.is_set() or not c.is_connected():
                    set_state(node, "OFFLINE", f"(buffered {db.count_unsynced(node)} rows)")
                    continue
                set_state(node, "ONLINE")
                flush_node(node, c)

            if restore_ms is not None and db.count_unsynced() == 0 and not outage.is_set():
                rec = (now_ms() - restore_ms) / 1000
                log(f"[BUFFER DRAINED] recovery {rec:.2f}s after restore | {replayed_since_restore} rows replayed")
                event("BUFFER_DRAINED", f"recovery_s={rec:.3f} rows={replayed_since_restore}")
                restore_ms = None
            log("-" * 105)
            wake.wait(timeout=config.PUBLISH_INTERVAL_SEC)
            wake.clear()
    except KeyboardInterrupt:
        log("\n[SHUTDOWN] Ctrl-C received")
    finally:
        stop.set()
        write_summary()
        for c in clients.values():
            stop_client(c)
        db.close_db()


if __name__ == "__main__":
    main()