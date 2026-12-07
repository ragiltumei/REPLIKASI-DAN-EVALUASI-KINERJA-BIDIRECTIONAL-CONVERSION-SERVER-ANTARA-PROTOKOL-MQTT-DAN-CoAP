# conversion_server.py
import asyncio
import csv
import json
import os
import time
import aiocoap
import paho.mqtt.client as mqtt
import psutil
import config


REQUIRED_FIELDS = {"id", "sequence", "sent_ts", "source", "payload"}


def init_csv(filepath, headers):
    os.makedirs(os.path.dirname(filepath), exist_ok=True)
    if not os.path.exists(filepath):
        with open(filepath, mode="w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(headers)


def append_csv(filepath, row):
    with open(filepath, mode="a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerow(row)


class ConversionServer:
    def __init__(self, loop):
        self.loop = loop
        self.coap_ctx = None
        self.processed_m2c_ids = set()
        self.processed_c2m_ids = set()
        self.mqtt_connected = False

        # Lokasi file log
        self.log_m2c = os.path.join(config.LOG_DIR, "conversion_m2c_log.csv")
        self.log_c2m = os.path.join(config.LOG_DIR, "conversion_c2m_log.csv")
        self.log_res = os.path.join(config.LOG_DIR, "conversion_resource_log.csv")

        init_csv(self.log_m2c, [
            "receive_ts", "convert_start_ts", "convert_end_ts",
            "conversion_delay_s", "message_id", "valid", "action", "coap_status"
        ])
        init_csv(self.log_c2m, [
            "poll_ts", "get_status", "message_id", "action",
            "publish_ts", "conversion_delay_s", "mqtt_status"
        ])
        init_csv(self.log_res, [
            "timestamp", "cpu_percent", "memory_mb"
        ])

        # Inisialisasi MQTT Client (kompatibel paho-mqtt v1 dan v2)
        if hasattr(mqtt, "CallbackAPIVersion"):
            self.mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        else:
            self.mqtt_client = mqtt.Client()

        self.mqtt_client.on_connect = self.on_mqtt_connect
        self.mqtt_client.on_disconnect = self.on_mqtt_disconnect
        self.mqtt_client.on_message = self.on_mqtt_message

    def on_mqtt_connect(self, client, userdata, flags, rc, *args):
        self.mqtt_connected = True
        print(f"[MQTT] Terhubung ke broker {config.MQTT_HOST}:{config.MQTT_PORT} (rc={rc})")
        client.subscribe(config.MQTT_TOPIC_M2C)
        print(f"[MQTT] Subscribe topik: {config.MQTT_TOPIC_M2C}")

    def on_mqtt_disconnect(self, client, userdata, *args):
        self.mqtt_connected = False
        print("[MQTT] Koneksi ke broker terputus.")

    def on_mqtt_message(self, client, userdata, msg):
        """Dipanggil di thread MQTT saat pesan masuk dari topik M2C."""
        receive_ts = time.time()
        payload_bytes = msg.payload
        asyncio.run_coroutine_threadsafe(
            self.handle_mqtt_to_coap(receive_ts, msg.topic, payload_bytes),
            self.loop
        )

    async def handle_mqtt_to_coap(self, receive_ts, topic, payload_bytes):
        """Alur 3.1: Validasi pesan MQTT lalu kirim CoAP POST."""
        convert_start_ts = time.time()
        try:
            data = json.loads(payload_bytes.decode("utf-8"))
            is_valid = REQUIRED_FIELDS.issubset(data.keys())
            msg_id = str(data.get("id", "UNKNOWN"))
        except Exception:
            is_valid = False
            msg_id = "INVALID_JSON"

        if not is_valid:
            print(f"[M2C] SKIP pesan tidak valid pada topik {topic} | ID={msg_id}")
            append_csv(self.log_m2c, [
                f"{receive_ts:.6f}", f"{convert_start_ts:.6f}", f"{time.time():.6f}",
                "0.000000", msg_id, "False", "skip_invalid", "NONE"
            ])
            return

        # Deduplikasi & pencegahan loop
        if msg_id in self.processed_m2c_ids:
            print(f"[M2C] SKIP duplikat | ID={msg_id}")
            append_csv(self.log_m2c, [
                f"{receive_ts:.6f}", f"{convert_start_ts:.6f}", f"{time.time():.6f}",
                "0.000000", msg_id, "True", "skip_duplicate", "NONE"
            ])
            return

        self.processed_m2c_ids.add(msg_id)

        try:
            request = aiocoap.Message(
                code=aiocoap.POST,
                uri=config.COAP_URI_M2C,
                payload=payload_bytes
            )
            response = await self.coap_ctx.request(request).response
            convert_end_ts = time.time()
            delay = convert_end_ts - receive_ts
            status = str(response.code)

            print(f"[M2C] OK | ID={msg_id} -> CoAP POST ({status}) | delay={delay:.4f}s")
            append_csv(self.log_m2c, [
                f"{receive_ts:.6f}", f"{convert_start_ts:.6f}", f"{convert_end_ts:.6f}",
                f"{delay:.6f}", msg_id, "True", "forwarded", status
            ])
        except Exception as e:
            convert_end_ts = time.time()
            print(f"[M2C] ERROR | ID={msg_id} | {e}")
            append_csv(self.log_m2c, [
                f"{receive_ts:.6f}", f"{convert_start_ts:.6f}", f"{convert_end_ts:.6f}",
                f"{(convert_end_ts - receive_ts):.6f}", msg_id, "True", "error", str(e)
            ])

    async def poll_coap_to_mqtt(self):
        """Alur 3.2: Polling CoAP GET tiap 1 detik, deduplikasi, lalu MQTT Publish."""
        print(f"[C2M] Mulai polling {config.COAP_URI_C2M} setiap {config.COAP_POLL_INTERVAL}s...")
        while True:
            poll_ts = time.time()
            try:
                request = aiocoap.Message(code=aiocoap.GET, uri=config.COAP_URI_C2M)
                response = await self.coap_ctx.request(request).response
                get_status = str(response.code)

                if response.code == aiocoap.CONTENT and response.payload:
                    receive_ts = time.time()
                    data = json.loads(response.payload.decode("utf-8"))
                    msg_id = str(data.get("id", "UNKNOWN"))

                    if msg_id in self.processed_c2m_ids:
                        # Sudah pernah dikirim -> skip agar tidak duplikat
                        append_csv(self.log_c2m, [
                            f"{poll_ts:.6f}", get_status, msg_id, "skip_duplicate",
                            "", "0.000000", "SKIPPED"
                        ])
                    else:
                        self.processed_c2m_ids.add(msg_id)
                        info = self.mqtt_client.publish(
                            config.MQTT_TOPIC_C2M, response.payload, qos=0
                        )
                        publish_ts = time.time()
                        delay = publish_ts - receive_ts
                        mqtt_status = "OK" if info.rc == mqtt.MQTT_ERR_SUCCESS else f"ERR_{info.rc}"

                        print(f"[C2M] PUBLISH | ID={msg_id} -> {config.MQTT_TOPIC_C2M} ({mqtt_status}) | delay={delay:.4f}s")
                        append_csv(self.log_c2m, [
                            f"{poll_ts:.6f}", get_status, msg_id, "publish",
                            f"{publish_ts:.6f}", f"{delay:.6f}", mqtt_status
                        ])
                else:
                    # 4.04 Not Found (belum ada data di CoAP server)
                    append_csv(self.log_c2m, [
                        f"{poll_ts:.6f}", get_status, "NONE", "empty",
                        "", "0.000000", "NONE"
                    ])
            except Exception as e:
                print(f"[C2M] Polling error: {e}")
                append_csv(self.log_c2m, [
                    f"{poll_ts:.6f}", f"ERR:{e}", "NONE", "error",
                    "", "0.000000", "ERROR"
                ])

            await asyncio.sleep(config.COAP_POLL_INTERVAL)

    async def monitor_resources(self):
        """Mencatat penggunaan CPU dan Memori proses conversion_server tiap 1 detik."""
        proc = psutil.Process(os.getpid())
        proc.cpu_percent(interval=None)  # inisialisasi baseline
        while True:
            await asyncio.sleep(1.0)
            cpu = proc.cpu_percent(interval=None)
            mem_mb = proc.memory_info().rss / (1024 * 1024)
            append_csv(self.log_res, [f"{time.time():.6f}", f"{cpu:.2f}", f"{mem_mb:.2f}"])

    async def start(self):
        self.coap_ctx = await aiocoap.Context.create_client_context()
        self.mqtt_client.connect(config.MQTT_HOST, config.MQTT_PORT, keepalive=60)
        self.mqtt_client.loop_start()

        print("=== Conversion Server Aktif ===")
        print(f" - M2C: MQTT({config.MQTT_TOPIC_M2C}) -> CoAP({config.COAP_URI_M2C})")
        print(f" - C2M: CoAP({config.COAP_URI_C2M}) -> MQTT({config.MQTT_TOPIC_C2M})")
        print("Tekan Ctrl+C untuk berhenti.\n")

        try:
            await asyncio.gather(
                self.poll_coap_to_mqtt(),
                self.monitor_resources()
            )
        finally:
            self.mqtt_client.loop_stop()
            self.mqtt_client.disconnect()


async def main():
    loop = asyncio.get_running_loop()
    server = ConversionServer(loop)
    await server.start()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nConversion Server dihentikan.")
        