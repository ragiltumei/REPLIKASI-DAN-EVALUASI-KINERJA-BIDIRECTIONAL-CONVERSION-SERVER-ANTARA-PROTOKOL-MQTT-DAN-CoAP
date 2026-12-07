# test_coap.py
import asyncio
import json
import time
import aiocoap
import config


async def main():
    protocol = await aiocoap.Context.create_client_context()

    # 1. Tes POST ke /coap-to-mqtt
    pesan = {
        "id": "TEST-001",
        "sequence": 1,
        "sent_ts": time.time(),
        "source": "coap_test",
        "payload": "halo dari CoAP"
    }
    req_post = aiocoap.Message(
        code=aiocoap.POST,
        uri=config.COAP_URI_C2M,
        payload=json.dumps(pesan).encode("utf-8")
    )
    resp_post = await protocol.request(req_post).response
    print("Hasil POST:", resp_post.code, resp_post.payload.decode("utf-8"))

    # 2. Tes GET dari /coap-to-mqtt
    req_get = aiocoap.Message(code=aiocoap.GET, uri=config.COAP_URI_C2M)
    resp_get = await protocol.request(req_get).response
    print("Hasil GET :", resp_get.code, resp_get.payload.decode("utf-8"))


if __name__ == "__main__":
    asyncio.run(main())