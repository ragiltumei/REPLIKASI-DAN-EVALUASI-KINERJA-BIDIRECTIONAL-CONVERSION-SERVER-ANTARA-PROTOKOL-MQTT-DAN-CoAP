# run_experiment.py
import argparse
import csv
import glob
import os
import socket
import subprocess
import sys
import time
import pandas as pd
import config

META_LOG = os.path.join(config.LOG_DIR, "experiment_runs.csv")


def clean_logs():
    os.makedirs(config.LOG_DIR, exist_ok=True)
    for f in glob.glob(os.path.join(config.LOG_DIR, "*.csv")):
        os.remove(f)
    print("[CLEAN] Seluruh file CSV lama di folder logs/ telah dibersihkan.")


def remove_scenario_rows(scenario_name):
    """Menghapus baris skenario tertentu saja (misal R2) agar tidak ganda saat diulang."""
    if os.path.exists(META_LOG) and os.path.getsize(META_LOG) > 0:
        df = pd.read_csv(META_LOG)
        df = df[df["scenario"] != scenario_name]
        df.to_csv(META_LOG, index=False)


def check_mqtt_broker():
    try:
        with socket.create_connection((config.MQTT_HOST, config.MQTT_PORT), timeout=2):
            return True
    except OSError:
        return False


def init_meta_csv(overwrite=True):
    os.makedirs(config.LOG_DIR, exist_ok=True)
    if overwrite or not os.path.exists(META_LOG):
        with open(META_LOG, mode="w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow([
                "run_id", "scenario", "direction", "step", "prefix",
                "target_count", "rate_per_sec", "payload_bytes",
                "start_ts", "end_ts"
            ])


def append_meta_csv(row):
    with open(META_LOG, mode="a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerow(row)


def run_single_session(run_id, scenario, direction, step, count, rate, payload_bytes):
    prefix = f"{run_id}"
    print(f"\n>>> [{run_id}] Arah={direction} | Paket={count} | Rate={rate:.3f} msg/s | Payload={payload_bytes}B")

    if direction == "M2C":
        recv_cmd = [sys.executable, "coap_client.py", "--mode", "get", "--interval", "0.01"]
        send_cmd = [
            sys.executable, "mqtt_publisher.py",
            "--count", str(count),
            "--rate", str(rate),
            "--payload-bytes", str(payload_bytes),
            "--prefix", prefix
        ]
    else:
        recv_cmd = [sys.executable, "mqtt_subscriber.py"]
        send_cmd = [
            sys.executable, "coap_client.py", "--mode", "post",
            "--count", str(count),
            "--rate", str(rate),
            "--payload-bytes", str(payload_bytes),
            "--prefix", prefix
        ]

    recv_proc = subprocess.Popen(
        recv_cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    time.sleep(0.8)

    start_ts = time.time()
    try:
        subprocess.run(send_cmd, check=True)
        time.sleep(2.5 if direction == "C2M" else 1.5)
    finally:
        end_ts = time.time()
        recv_proc.terminate()
        try:
            recv_proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            recv_proc.kill()

    append_meta_csv([
        run_id, scenario, direction, step, prefix,
        count, f"{rate:.4f}", payload_bytes,
        f"{start_ts:.6f}", f"{end_ts:.6f}"
    ])
    print(f"<<< [{run_id}] Selesai dalam {end_ts - start_ts:.2f} detik.")


def main():
    parser = argparse.ArgumentParser(description="Otomasi Eksperimen Lengkap MQTT <-> CoAP")
    parser.add_argument("--scenario", choices=["article", "matrix", "r2", "all"], default="all")
    parser.add_argument("--payload-bytes", type=int, default=1024)
    parser.add_argument("--minute-sec", type=float, default=60.0)
    args = parser.parse_args()

    if not check_mqtt_broker():
        print(f"ERROR: MQTT Broker tidak aktif di {config.MQTT_HOST}:{config.MQTT_PORT}.")
        print("Jalankan 'mosquitto -v' di terminal lain terlebih dahulu.")
        sys.exit(1)

    if args.scenario == "r2":
        remove_scenario_rows("R2")
        init_meta_csv(overwrite=False)
    else:
        clean_logs()
        init_meta_csv(overwrite=True)

    coap_proc = subprocess.Popen(
        [sys.executable, "coap_server.py"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    time.sleep(1.0)

    conv_proc = subprocess.Popen(
        [sys.executable, "conversion_server.py"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    time.sleep(1.5)

    print("=== MEMULAI EKSPERIMEN OTOMATIS ===")
    print(f"Skenario : {args.scenario} | Payload : {args.payload_bytes} byte\n")

    try:
        if args.scenario in ("article", "all"):
            for direction in ("M2C", "C2M"):
                for idx, rate in enumerate([10.0, 20.0], start=1):
                    run_id = f"ART_{direction}_{int(rate)}mps"
                    run_single_session(
                        run_id=run_id,
                        scenario="article",
                        direction=direction,
                        step=idx,
                        count=200,
                        rate=rate,
                        payload_bytes=args.payload_bytes
                    )

        if args.scenario in ("matrix", "all", "r2"):
            matrix_targets = [("R2", "C2M")] if args.scenario == "r2" else [("R1", "M2C"), ("R2", "C2M")]
            for code, direction in matrix_targets:
                for minute in range(1, 11):
                    count = 10 * minute
                    rate = count / args.minute_sec
                    run_id = f"{code}_M{minute:02d}"
                    run_single_session(
                        run_id=run_id,
                        scenario=code,
                        direction=direction,
                        step=minute,
                        count=count,
                        rate=rate,
                        payload_bytes=args.payload_bytes
                    )
    finally:
        conv_proc.terminate()
        coap_proc.terminate()
        print("\n[STOP] CoAP Server dan Conversion Server latar belakang telah dimatikan.")

    print("=== SEMUA EKSPERIMEN SELESAI ===")
    print(f"Metadata tersimpan di: {META_LOG}")


if __name__ == "__main__":
    main()