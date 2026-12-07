# coap_client.py
import argparse
import asyncio
import csv
import json
import os
import time
import aiocoap
import config


def init_csv(filepath, headers):
    os.makedirs(os.path.dirname(filepath), exist_ok=True)
    if not os.path.exists(filepath):
        with open(filepath, mode="w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(headers)


def append_csv(filepath, row):
    with open(filepath, mode="a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerow(row)


async def run_post(args):
    log_path = os.path.join(config.LOG_DIR, "coap_post_log.csv")
    init_csv(log_path, ["sent_ts", "message_id", "sequence", "payload_bytes", "response_code"])

    protocol = await aiocoap.Context.create_client_context()
    payload_text = "B" * args.payload_bytes
    interval = 1.0 / args.rate if args.rate > 0 else 0
    start_time = time.time()

    print(f"[CoAP POST] Mengirim {args.count} pesan ke {config.COAP_URI_C2M} ({args.rate} msg/s)...")
    try:
        for seq in range(1, args.count + 1):
            sent_ts = time.time()
            msg_id = f"{args.prefix}-{int(start_time)}-{seq:04d}"
            data = {
                "id": msg_id,
                "sequence": seq,
                "sent_ts": sent_ts,
                "source": "coap_post_client",
                "payload": payload_text
            }
            raw = json.dumps(data).encode("utf-8")
            req = aiocoap.Message(code=aiocoap.POST, uri=config.COAP_URI_C2M, payload=raw)

            try:
                resp = await asyncio.wait_for(protocol.request(req).response, timeout=2.0)
                code_str = str(resp.code)
            except asyncio.TimeoutError:
                code_str = "TIMEOUT"
            except Exception as e:
                code_str = f"ERR:{e}"

            print(f"[CoAP POST] Sent ID={msg_id} | seq={seq} | size={len(raw)}B | resp={code_str}")
            append_csv(log_path, [f"{sent_ts:.6f}", msg_id, seq, len(raw), code_str])

            if seq < args.count and interval > 0:
                next_time = start_time + seq * interval
                sleep_dur = next_time - time.time()
                if sleep_dur > 0:
                    await asyncio.sleep(sleep_dur)
    finally:
        await protocol.shutdown()

    print(f"[CoAP POST] Selesai. Log tersimpan di {log_path}")


async def run_get(args):
    log_path = os.path.join(config.LOG_DIR, "coap_get_log.csv")
    init_csv(log_path, [
        "receive_ts", "sent_ts", "e2e_delay_s",
        "message_id", "sequence", "payload_bytes", "response_code"
    ])

    protocol = await aiocoap.Context.create_client_context()
    seen_ids = set()
    print(f"[CoAP GET] Memantau {config.COAP_URI_M2C} setiap {args.interval}s... (Ctrl+C untuk berhenti)\n")

    try:
        while True:
            try:
                req = aiocoap.Message(code=aiocoap.GET, uri=config.COAP_URI_M2C)
                resp = await asyncio.wait_for(protocol.request(req).response, timeout=2.0)
                receive_ts = time.time()

                if resp.code == aiocoap.CONTENT and resp.payload:
                    data = json.loads(resp.payload.decode("utf-8"))
                    msg_id = str(data.get("id", "UNKNOWN"))
                    if msg_id not in seen_ids:
                        seen_ids.add(msg_id)
                        seq = data.get("sequence", "")
                        sent_ts = float(data.get("sent_ts", 0))
                        e2e_delay = receive_ts - sent_ts if sent_ts > 0 else 0.0
                        size = len(resp.payload)

                        print(f"[CoAP GET] Recv ID={msg_id} | seq={seq} | size={size}B | E2E delay={e2e_delay:.4f}s")
                        append_csv(log_path, [
                            f"{receive_ts:.6f}", f"{sent_ts:.6f}", f"{e2e_delay:.6f}",
                            msg_id, seq, size, str(resp.code)
                        ])
            except asyncio.TimeoutError:
                print("[CoAP GET] Timeout menunggu respons server (2.0s)")
            except Exception as e:
                print(f"[CoAP GET] Error: {e}")

            if args.once:
                break
            await asyncio.sleep(args.interval)
    finally:
        await protocol.shutdown()


def main():
    parser = argparse.ArgumentParser(description="CoAP POST & GET Client")
    parser.add_argument("--mode", choices=["post", "get"], required=True, help="Pilih mode post atau get")
    parser.add_argument("--count", type=int, default=5, help="[POST] Jumlah pesan")
    parser.add_argument("--rate", type=float, default=1.0, help="[POST] Laju pengiriman (pesan/detik)")
    parser.add_argument("--payload-bytes", type=int, default=128, help="[POST] Ukuran payload (byte)")
    parser.add_argument("--prefix", type=str, default="C2M", help="[POST] Prefix ID pesan")
    parser.add_argument("--interval", type=float, default=0.2, help="[GET] Interval cek resource (detik)")
    parser.add_argument("--once", action="store_true", help="[GET] Cek sekali lalu keluar")
    args = parser.parse_args()

    try:
        if args.mode == "post":
            asyncio.run(run_post(args))
        else:
            asyncio.run(run_get(args))
    except KeyboardInterrupt:
        print("\n[CoAP Client] Dihentikan.")


if __name__ == "__main__":
    main()