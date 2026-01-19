from flask import Flask, request, jsonify
import requests
import uuid
import time

app = Flask(__name__)

LOGGING_SERVICE_URL = "http://localhost:5101"
MESSAGES_SERVICE_URL = "http://localhost:5102"


def post_with_retry(url: str, payload: dict, max_retries: int = 5, base_delay: float = 0.5):
    last_exc = None
    delay = base_delay
    for attempt in range(1, max_retries + 1):
        try:
            print(f"[facade-service] Retry attempt {attempt}/{max_retries} -> {url}")
            r = requests.post(url, json=payload, timeout=2.0)
            r.raise_for_status()
            return r
        except Exception as e:
            last_exc = e
            print(f"[facade-service] Attempt {attempt} failed: {e}")
            if attempt < max_retries:
                time.sleep(delay)
                delay *= 2
    raise last_exc


@app.route("/send", methods=["POST"])
def send_msg():
    data = request.get_json(silent=True) or {}
    msg = data.get("msg")
    if msg is None:
        return jsonify({"error": "JSON with field 'msg' required"}), 400

    msg_uuid = str(uuid.uuid4())
    payload = {"uuid": msg_uuid, "msg": msg}

    print(f"[facade-service] Received msg='{msg}', UUID={msg_uuid}")
    try:
        resp = post_with_retry(f"{LOGGING_SERVICE_URL}/log", payload)
        status = (resp.json() or {}).get("status", "unknown")
        return jsonify({"uuid": msg_uuid, "logging_status": status}), 200
    except Exception as e:
        print(f"[facade-service] FINAL failure after retries: {e}")
        return jsonify({"error": "logging-service unavailable after retries", "uuid": msg_uuid}), 502


@app.route("/send_test_dedup", methods=["POST"])
def send_test_dedup():
    data = request.get_json(silent=True) or {}
    msg = data.get("msg", "dedup-test")
    fixed_uuid = str(uuid.uuid4())
    payload = {"uuid": fixed_uuid, "msg": msg}

    print(f"[facade-service] Dedup test: sending same UUID twice -> {fixed_uuid}")
    r1 = post_with_retry(f"{LOGGING_SERVICE_URL}/log", payload)
    r2 = post_with_retry(f"{LOGGING_SERVICE_URL}/log", payload)
    return jsonify({
        "uuid": fixed_uuid,
        "first": (r1.json() or {}),
        "second": (r2.json() or {})
    }), 200


@app.route("/result", methods=["GET"])
def result():
    try:
        logs_resp = requests.get(f"{LOGGING_SERVICE_URL}/log", timeout=2.0)
        logs_resp.raise_for_status()
        logs_text = logs_resp.text
    except Exception as e:
        print(f"[facade-service] logging-service GET error: {e}")
        logs_text = "<logging-service unavailable>"

    try:
        msg_resp = requests.get(f"{MESSAGES_SERVICE_URL}/msg", timeout=2.0)
        msg_resp.raise_for_status()
        static_text = msg_resp.text
    except Exception as e:
        print(f"[facade-service] messages-service GET error: {e}")
        static_text = "<messages-service unavailable>"

    combined = f"{static_text}\nMessages: {logs_text}"
    print(f"[facade-service] Returning combined response:\n{combined}")
    return combined, 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5100, debug=True)
