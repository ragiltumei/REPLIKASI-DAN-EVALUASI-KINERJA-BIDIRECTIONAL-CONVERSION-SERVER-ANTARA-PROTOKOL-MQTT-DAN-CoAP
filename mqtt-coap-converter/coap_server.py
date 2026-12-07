# coap_server.py
import asyncio
import csv
import json
import os
import time
import aiocoap
import aiocoap.resource as resource
import config


def init_log_file(filepath):
    os.makedirs(os.path.dirname(filepath), exist_ok=True)
    if not os.path.exists(filepath):
        with open(filepath, mode="w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                "server_ts", "resource", "method", "message_id",
                "sent_ts", "payload_bytes", "response_code"
            ])


def append_log(filepath, row):
    with open(filepath, mode="a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(row)


class MessageResource(resource.Resource):
    """Resource CoAP yang menyimpan pesan terbaru untuk POST dan GET."""

    def __init__(self, name, log_path):
        super().__init__()
        self.name = name
        self.log_path = log_path
        self.latest_payload = None

    async def render_post(self, request):
        now = time.time()
        self.latest_payload = request.payload
        payload_size = len(self.latest_payload)

        msg_id = "UNKNOWN"
        sent_ts = ""
        try:
            data = json.loads(self.latest_payload.decode("utf-8"))
            msg_id = data.get("id", "UNKNOWN")
            sent_ts = data.get("sent_ts", "")
        except Exception:
            pass

        resp_code = aiocoap.CHANGED  # 2.04 Changed
        print(f"[CoAP POST] /{self.name} | ID={msg_id} | size={payload_size}B | code={resp_code}")

        append_log(self.log_path, [
            f"{now:.6f}", self.name, "POST", msg_id,
            sent_ts, payload_size, str(resp_code)
        ])

        ack_payload = json.dumps({"status": "saved", "id": msg_id}).encode("utf-8")
        return aiocoap.Message(code=resp_code, payload=ack_payload)

    async def render_get(self, request):
        now = time.time()

        if self.latest_payload is None:
            resp_code = aiocoap.NOT_FOUND  # 4.04 Not Found
            return aiocoap.Message(code=resp_code, payload=b"")

        payload_size = len(self.latest_payload)
        msg_id = "UNKNOWN"
        sent_ts = ""
        try:
            data = json.loads(self.latest_payload.decode("utf-8"))
            msg_id = data.get("id", "UNKNOWN")
            sent_ts = data.get("sent_ts", "")
        except Exception:
            pass

        resp_code = aiocoap.CONTENT  # 2.05 Content
        print(f"[CoAP GET ] /{self.name} | ID={msg_id} | size={payload_size}B | code={resp_code}")

        append_log(self.log_path, [
            f"{now:.6f}", self.name, "GET", msg_id,
            sent_ts, payload_size, str(resp_code)
        ])

        return aiocoap.Message(code=resp_code, payload=self.latest_payload)


async def main():
    log_path = os.path.join(config.LOG_DIR, "coap_server_log.csv")
    init_log_file(log_path)

    root = resource.Site()
    root.add_resource(
        [config.COAP_PATH_M2C],
        MessageResource(config.COAP_PATH_M2C, log_path)
    )
    root.add_resource(
        [config.COAP_PATH_C2M],
        MessageResource(config.COAP_PATH_C2M, log_path)
    )

    await aiocoap.Context.create_server_context(
        root, bind=(config.COAP_HOST, config.COAP_PORT)
    )

    print(f"CoAP Server aktif di coap://{config.COAP_HOST}:{config.COAP_PORT}")
    print(f" - Resource M2C : /{config.COAP_PATH_M2C}")
    print(f" - Resource C2M : /{config.COAP_PATH_C2M}")
    print(f" - File Log     : {log_path}")
    print("Tekan Ctrl+C untuk berhenti.\n")

    await asyncio.get_running_loop().create_future()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nCoAP Server dihentikan.")