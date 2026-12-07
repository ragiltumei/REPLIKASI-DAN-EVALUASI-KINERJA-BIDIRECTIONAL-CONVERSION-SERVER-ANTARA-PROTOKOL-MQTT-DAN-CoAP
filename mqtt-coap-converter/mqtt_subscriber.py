# mqtt_subscriber.py
import csv
import json
import os
import time
import paho.mqtt.client as mqtt
import config

LOG_PATH = os.path.join(config.LOG_DIR, "mqtt_sub_log.csv")


def init_csv(filepath):
    os.makedirs(os.path.dirname(filepath), exist_ok=True)
    if not os.path.exists(filepath):
        with open(filepath, mode="w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow([
                "receive_ts", "sent_ts", "e2e_delay_s",
                "message_id", "sequence", "payload_bytes", "valid"
            ])


def append_csv(filepath, row):
    with open(filepath, mode="a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerow(row)


def on_connect(client, userdata, flags, rc, *args):
    print(f"[MQTT SUB] Terhubung ke {config.MQTT_HOST}:{config.MQTT_PORT} (rc={rc})")
    client.subscribe(config.MQTT_TOPIC_C2M)
    print(f"[MQTT SUB] Mendengarkan topik '{config.MQTT_TOPIC_C2M}'... (Ctrl+C untuk berhenti)\n")


def on_message(client, userdata, msg):
    receive_ts = time.time()
    payload_bytes = len(msg.payload)
    try:
        data = json.loads(msg.payload.decode("utf-8"))
        msg_id = str(data.get("id", "UNKNOWN"))
        seq = data.get("sequence", "")
        sent_ts = float(data.get("sent_ts", 0))
        e2e_delay = receive_ts - sent_ts if sent_ts > 0 else 0.0
        valid = True
    except Exception:
        msg_id, seq, sent_ts, e2e_delay, valid = "INVALID", "", 0.0, 0.0, False

    print(f"[MQTT SUB] Recv ID={msg_id} | seq={seq} | size={payload_bytes}B | E2E delay={e2e_delay:.4f}s")
    append_csv(LOG_PATH, [
        f"{receive_ts:.6f}", f"{sent_ts:.6f}", f"{e2e_delay:.6f}",
        msg_id, seq, payload_bytes, str(valid)
    ])


def main():
    init_csv(LOG_PATH)
    if hasattr(mqtt, "CallbackAPIVersion"):
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    else:
        client = mqtt.Client()

    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(config.MQTT_HOST, config.MQTT_PORT, keepalive=60)

    try:
        client.loop_forever()
    except KeyboardInterrupt:
        print("\n[MQTT SUB] Dihentikan.")
        client.disconnect()


if __name__ == "__main__":
    main()
    