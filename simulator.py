# simulator.py
# Virtual ESP32-S3 Edge Node Telemetry & Coupled Contamination Physics Model

import math
import random
import time
from datetime import datetime
from config import NODES


class WaterQualitySimulator:
    def __init__(self):
        # Active silt/sewage intrusion events: {node_name: {"start_time": float, "peak_ntu": float}}
        self.intrusion_events = {}
        # Supply interruption state (flow_lpm = 0): {node_name: bool}
        self.supply_interrupted = {node: False for node in NODES}

    def trigger_intrusion(self, node_name: str, peak_ntu: float = 300.0):
        """Triggers a rainfall-induced silt/sewage intrusion event on a specific node."""
        if node_name in NODES:
            self.intrusion_events[node_name] = {
                "start_time": time.time(),
                "peak_ntu": peak_ntu,
            }

    def toggle_supply_interruption(self, node_name: str) -> bool:
        """Toggles zero-flow supply interruption on a specific node."""
        if node_name in NODES:
            self.supply_interrupted[node_name] = not self.supply_interrupted[node_name]
            return self.supply_interrupted[node_name]
        return False

    def reset_all(self):
        """Resets all nodes back to nominal baseline conditions."""
        self.intrusion_events.clear()
        for node in self.supply_interrupted:
            self.supply_interrupted[node] = False

    def generate_payload(self, node_name: str) -> dict:
        """
        Generates a client-stamped ThingsBoard telemetry payload with coupled
        physical behavior across all five water quality parameters.
        """
        node_info = NODES[node_name]

        # 1. Diurnal water temperature (16.0 - 24.0 °C over 24h cycle + Gaussian noise)
        hour_float = datetime.now().hour + (datetime.now().minute / 60.0)
        diurnal_wave = 4.0 * math.sin((2.0 * math.pi / 24.0) * (hour_float - 8.0))
        water_temp_c = round(20.0 + diurnal_wave + random.gauss(0, 0.1), 1)

        # 2. Nominal baseline parameters
        turbidity_ntu = random.uniform(2.5, 7.5)    # Nominal: 2 - 8 NTU
        tds_ppm = random.uniform(135.0, 225.0)      # Nominal: 120 - 250 ppm
        ph = random.uniform(7.00, 7.45)             # Nominal: 6.8 - 7.6
        flow_lpm = random.uniform(10.0, 16.0)       # Nominal: 8 - 18 L/min

        # 3. Coupled Silt/Sewage Intrusion Event (Fast Rise + Exponential Washout)
        if node_name in self.intrusion_events:
            event = self.intrusion_events[node_name]
            elapsed_sec = time.time() - event["start_time"]
            peak_ntu = event["peak_ntu"]

            # Fast rising limb (tau = 8s) and slow exponential washout (tau = 90s)
            intrusion_factor = (1.0 - math.exp(-elapsed_sec / 8.0)) * math.exp(-elapsed_sec / 90.0)

            # Clear event once washout decays below 1%
            if elapsed_sec > 20.0 and intrusion_factor < 0.01:
                del self.intrusion_events[node_name]
            else:
                # A. Sharp turbidity rise
                turbidity_ntu += peak_ntu * intrusion_factor

                # B. Proportional TDS rise (dissolved load coupling coefficient = 1.4 ppm/NTU)
                tds_ppm += (peak_ntu * 1.4) * intrusion_factor

                # C. Non-linear pH depression with physical floor at 5.2
                ph_drop = 1.65 * (1.0 - math.exp(-1.5 * intrusion_factor))
                ph = max(5.20, ph - ph_drop)

                # D. Pressure transient during initial pipe/channel breach (first 15s)
                if elapsed_sec < 15.0:
                    flow_lpm += 6.0 * math.sin((math.pi / 15.0) * elapsed_sec)

        # 4. Supply Interruption Override (Zero flow)
        if self.supply_interrupted[node_name]:
            flow_lpm = 0.0

        # Construct client-stamped payload (Unix epoch milliseconds)
        return {
            "ts": int(time.time() * 1000),
            "values": {
                "ph": round(ph, 2),
                "turbidity_ntu": round(turbidity_ntu, 1),
                "tds_ppm": round(tds_ppm),
                "water_temp_c": water_temp_c,
                "flow_lpm": round(flow_lpm, 1),
                "latitude": node_info["latitude"],
                "longitude": node_info["longitude"],
                "rssi": random.randint(-75, -55),
                "buffer_depth": 0,
            },
        }
