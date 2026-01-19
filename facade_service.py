from flask import Flask, request, jsonify
import requests
import uuid

app = Flask(__name__)

LOGGING_SERVICE_URL = "http://localhost:5101"
MESSAGES_SERVICE_URL = "http://localhost:5102"


@app.route("/send", methods=["POST"])
def handle_post():
    data = request.get_json()
    if not data or "msg" not in data:
        return jsonify({"error": "JSON with field 'msg' required"}), 400

    msg = data["msg"]
    msg_uuid = str(uuid.uuid4())

    print(f"[facade-service] Received msg='{msg}', generated UUID={msg_uuid}")

    payload = {"uuid": msg_uuid, "msg": msg}

    try:
        resp = requests.post(f"{LOGGING_SERVICE_URL}/log", json=payload, timeout=2.0)
        resp.raise_for_status()
    except Exception as e:
        print(f"[facade-service] Error sending to logging-service: {e}")
        return jsonify({"error": "logging-service unavailable"}), 502

    return jsonify({"status": "stored", "uuid": msg_uuid}), 200


@app.route("/result", methods=["GET"])
def handle_get():
    try:
        log_resp = requests.get(f"{LOGGING_SERVICE_URL}/log", timeout=2.0)
        log_resp.raise_for_status()
        logs_text = log_resp.text
    except Exception as e:
        print(f"[facade-service] Error calling logging-service: {e}")
        logs_text = "<logging-service unavailable>"

    try:
        msg_resp = requests.get(f"{MESSAGES_SERVICE_URL}/msg", timeout=2.0)
        msg_resp.raise_for_status()
        static_text = msg_resp.text
    except Exception as e:
        print(f"[facade-service] Error calling messages-service: {e}")
        static_text = "<messages-service unavailable>"

    combined = f"{static_text}\nMessages: {logs_text} \n"
    print(f"[facade-service] Returning combined response:\n{combined}")
    return combined, 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5100, debug=True)
