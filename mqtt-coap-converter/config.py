# Konfigurasi terpusat alamat IP, port, topik MQTT, dan resource CoAP

# 1. Konfigurasi MQTT Broker (TCP)
MQTT_HOST = "127.0.0.1"
MQTT_PORT = 1883
MQTT_TOPIC_M2C = "iot/mqtt-to-coap"  # Arah MQTT -> CoAP
MQTT_TOPIC_C2M = "iot/coap-to-mqtt"  # Arah CoAP -> MQTT

# 2. Konfigurasi CoAP Server (UDP)
COAP_HOST = "127.0.0.1"
COAP_PORT = 5683
COAP_PATH_M2C = "mqtt-to-coap"       # Resource tujuan dari MQTT
COAP_PATH_C2M = "coap-to-mqtt"       # Resource sumber ke MQTT

COAP_URI_M2C = f"coap://{COAP_HOST}:{COAP_PORT}/{COAP_PATH_M2C}"
COAP_URI_C2M = f"coap://{COAP_HOST}:{COAP_PORT}/{COAP_PATH_C2M}"

# 3. Parameter Default Konversi & Eksperimen
COAP_POLL_INTERVAL = 1.0             # Interval polling GET (detik) sesuai panduan
LOG_DIR = "logs"