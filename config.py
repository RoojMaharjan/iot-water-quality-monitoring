# config.py
# ThingsBoard MQTT/TLS connection, store-and-forward tuning and scripted scenarios.
# Every tunable can be overridden with an environment variable so the same code runs
# against eu.thingsboard.cloud (TLS, 8883) or a local broker for dry-run testing.
import os
import os
from dotenv import load_dotenv
load_dotenv()



THINGSBOARD_HOST = os.getenv("TB_HOST", "eu.thingsboard.cloud")
THINGSBOARD_PORT = int(os.getenv("TB_PORT", "8883"))   # 8883 = TLS (mandatory for submission)
USE_TLS = os.getenv("TB_TLS", "1") == "1"              # set TB_TLS=0 ONLY for local dry runs
TELEMETRY_TOPIC = "v1/devices/me/telemetry"
PUBLISH_INTERVAL_SEC = float(os.getenv("PUBLISH_INTERVAL", "5"))

# --- Store-and-forward tuning (justify each value in manuscript Sec 6.2 / 7.2) ---
DB_FILE = os.getenv("DB_FILE", "water_buffer.db")
BUFFER_MAX_ROWS = int(os.getenv("BUFFER_MAX_ROWS", "10000"))  # ~4.6 h of outage at 3 nodes x 5 s
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "50"))               # rows per replay publish (array form)
PUBACK_TIMEOUT_SEC = 5.0                                      # wait for QoS 1 PUBACK before keeping row unsynced
BACKOFF_MIN_SEC = 1                                           # paho exponential reconnect backoff (min)
BACKOFF_MAX_SEC = 60                                          # ... capped here to limit radio/power cost
RECONNECT_WAIT_SEC = 15                                       # max wait for reconnect before flushing

# --- Scripted, repeatable scenario timelines: (seconds_from_start, action) ---
# actions: intrusion:<node>:<peak_ntu> | supply:<node> | outage_on | outage_off | reset | end
SCENARIOS = {
    "demo": [
        (20, "intrusion:WQ-Node-01:280"),
        (45, "intrusion:WQ-Node-02:450"),
        (150, "outage_on"),
        (330, "outage_off"),
        (420, "supply:WQ-Node-03"),
        (460, "supply:WQ-Node-03"),
        (520, "end"),
    ],
    # >=10 alarm events for the alarm-activation-delay metric (3 nodes x 4 rounds = 12 intrusions)
    "alarms": [(30 + 150 * i + 10 * n, f"intrusion:WQ-Node-0{n + 1}:{[300, 450, 350][n]}")
               for i in range(4) for n in range(3)] + [(30 + 150 * 4 + 120, "end")],
    # outage-only run for flush-throughput / batch-size sweeps
    "outage": [(30, "outage_on"), (150, "outage_off"), (240, "end")],
}

NODES = {
    "WQ-Node-01": {
        "location": "Trishuli River - Battar (Bidur)",
        "token": os.getenv("TB_TOKEN_01", ""),
        "latitude": 27.8965,
        "longitude": 85.1394,
    },
    "WQ-Node-02": {
        "location": "Trishuli River - Devighat (Bidur)",
        "token": os.getenv("TB_TOKEN_02", ""),
        "latitude": 27.8768,
        "longitude": 85.1255,
    },
    "WQ-Node-03": {
        "location": "Tadi Khola - Bidur Intake",
        "token": os.getenv("TB_TOKEN_03", ""),
        "latitude": 27.9125,
        "longitude": 85.1510,
    },
}