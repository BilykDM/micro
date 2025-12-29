import os
import random
import requests
from flask import Flask, jsonify, request

app = Flask(__name__)

CONFIG_SERVER_URL = os.getenv("CONFIG_SERVER_URL", "http://127.0.0.1:5200")
TIMEOUT = float(os.getenv("HTTP_TIMEOUT", "1.0"))

def get_instances(service_name: str):
    r = requests.get(f"{CONFIG_SERVER_URL}/services/{service_name}", timeout=TIMEOUT)
    r.raise_for_status()
    data = r.json()
    return data.get("instances", [])

def call_instances_random_failover(method: str, instances: list[str], path: str, json_body=None):
    if not instances:
        return None, {"error": "No instances returned from config-server"}, 503

    start = random.randrange(len(instances))
    for i in range(len(instances)):
        base = instances[(start + i) % len(instances)]
        url = f"{base}{path}"
        try:
            if method == "GET":
                resp = requests.get(url, timeout=TIMEOUT)
            else:
                resp = requests.post(url, json=json_body, timeout=TIMEOUT)

            payload = resp.json() if "application/json" in resp.headers.get("Content-Type", "") else {"raw": resp.text}
            return base, payload, resp.status_code
        except Exception as e:
            print(f"[facade-service] instance failed base={base} err={repr(e)}")
            continue

    return None, {"error": "All instances unavailable"}, 503

@app.get("/health")
def health():
    return jsonify({"status": "ok", "config_server": CONFIG_SERVER_URL})

@app.post("/send")
def send_msg():
    data = request.get_json(silent=True) or {}
    msg = data.get("msg")
    if not msg:
        return jsonify({"error": "Field 'msg' is required"}), 400

    logging_instances = get_instances("logging-service")
    base, payload, code = call_instances_random_failover("POST", logging_instances, "/log", json_body={"msg": msg})
    return jsonify({"selected_instance": base, "result": payload}), code

@app.get("/read")
def read_msgs():
    logging_instances = get_instances("logging-service")
    base, payload, code = call_instances_random_failover("GET", logging_instances, "/logs")
    return jsonify({"selected_instance": base, "result": payload}), code

@app.get("/result")
def result():
    msg_instances = get_instances("messages-service")
    m_base, m_payload, _ = call_instances_random_failover("GET", msg_instances, "/msg")

    logging_instances = get_instances("logging-service")
    l_base, l_payload, _ = call_instances_random_failover("GET", logging_instances, "/logs")

    return jsonify({
        "messages_service": {"selected_instance": m_base, "result": m_payload},
        "logging_service": {"selected_instance": l_base, "result": l_payload},
    }), 200

if __name__ == "__main__":
    port = int(os.getenv("PORT", "8100"))
    app.run(host="0.0.0.0", port=port, debug=True)
