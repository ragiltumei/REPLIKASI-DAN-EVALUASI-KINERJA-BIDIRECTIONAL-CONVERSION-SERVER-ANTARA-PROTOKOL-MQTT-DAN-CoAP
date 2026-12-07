# mqtt_publisher.py
import argparse
import csv
import json
import os
import time
import paho.mqtt.client as mqtt
import config


def init_csv(filepath):
    os.makedirs(os.path.dirname(filepath), exist_ok=True)
    if not os.path.exists(filepath):
        with open(filepath, mode="w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(["sent_ts", "message_id", "sequence", "payload_bytes"])


def append_csv(filepath, row):
    with open(filepath, mode="a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerow(row)


def main():
    parser = argparse.ArgumentParser(description="MQTT Publisher untuk uji MQTT -> CoAP")
    parser.add_argument("--count", type=int, default=5, help="Jumlah pesan yang dikirim")
    parser.add_argument("--rate", type=float, default=1.0, help="Laju pengiriman (pesan/detik)")
    parser.add_argument("--payload-bytes", type=int, default=128, help="Ukuran isi payload (byte)")
    parser.add_argument("--prefix", type=str, default="M2C", help="Prefix ID pesan")
    args = parser.parse_args()

    log_path = os.path.join(config.LOG_DIR, "mqtt_pub_log.csv")
    init_csv(log_path)

    if hasattr(mqtt, "CallbackAPIVersion"):
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    else:
        client = mqtt.Client()

    client.connect(config.MQTT_HOST, config.MQTT_PORT, keepalive=60)
    client.loop_start()
    time.sleep(0.3)

    payload_text = "A" * args.payload_bytes
    interval = 1.0 / args.rate if args.rate > 0 else 0
    start_time = time.time()

    print(f"[MQTT PUB] Mengirim {args.count} pesan ke '{config.MQTT_TOPIC_M2C}' ({args.rate} msg/s)...")
    for seq in range(1, args.count + 1):
        sent_ts = time.time()
        msg_id = f"{args.prefix}-{int(start_time)}-{seq:04d}"
        data = {
            "id": msg_id,
            "sequence": seq,
            "sent_ts": sent_ts,
            "source": "mqtt_publisher",
            "payload": payload_text
        }
        raw = json.dumps(data).encode("utf-8")
        info = client.publish(config.MQTT_TOPIC_M2C, raw, qos=0)
        info.wait_for_publish()

        print(f"[MQTT PUB] Sent ID={msg_id} | seq={seq} | size={len(raw)}B")
        append_csv(log_path, [f"{sent_ts:.6f}", msg_id, seq, len(raw)])

        if seq < args.count and interval > 0:
            next_time = start_time + seq * interval
            sleep_dur = next_time - time.time()
            if sleep_dur > 0:
                time.sleep(sleep_dur)

    time.sleep(0.3)
    client.loop_stop()
    client.disconnect()
    print(f"[MQTT PUB] Selesai. Log tersimpan di {log_path}")


if __name__ == "__main__":
    main()