import os
import random
import requests
from flask import Flask, jsonify, request

app = Flask(__name__)

LOGGING_INSTANCES = os.getenv(
    "LOGGING_INSTANCES",
    "http://127.0.0.1:8181,http://127.0.0.1:8182,http://127.0.0.1:8183"
).split(",")

TIMEOUT = float(os.getenv("HTTP_TIMEOUT", "1.0"))

def call_with_failover(method: str, path: str, json_body=None):
    instances = [x.strip() for x in LOGGING_INSTANCES if x.strip()]
    if not instances:
        return None, {"error": "No logging instances configured"}, 503

    start = random.randrange(len(instances))
    for i in range(len(instances)):
        base = instances[(start + i) % len(instances)]
        url = f"{base}{path}"
        try:
            if method == "GET":
                resp = requests.get(url, timeout=TIMEOUT)
            else:
                resp = requests.post(url, json=json_body, timeout=TIMEOUT)
            return base, resp.json(), resp.status_code
        except Exception as e:
            print(f"[facade-service] instance failed base={base} err={repr(e)}")
            continue

    return None, {"error": "All logging-service instances unavailable"}, 503

@app.get("/health")
def health():
    return jsonify({"status": "ok", "logging_instances": LOGGING_INSTANCES})

@app.post("/send")
def send_msg():
    data = request.get_json(silent=True) or {}
    msg = data.get("msg")
    if not msg:
        return jsonify({"error": "Field 'msg' is required"}), 400

    base, payload, code = call_with_failover("POST", "/log", json_body={"msg": msg})
    return jsonify({"selected_instance": base, "result": payload}), code

@app.get("/read")
def read_msgs():
    base, payload, code = call_with_failover("GET", "/logs")
    return jsonify({"selected_instance": base, "result": payload}), code

if __name__ == "__main__":
    port = int(os.getenv("PORT", "8100"))
    app.run(host="0.0.0.0", port=port, debug=True)
