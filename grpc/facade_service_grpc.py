from flask import Flask, request, jsonify
import uuid
import time
import grpc
import requests

import logging_pb2
import logging_pb2_grpc

app = Flask(__name__)

GRPC_LOGGING_ADDR = "localhost:5201"
MESSAGES_SERVICE_URL = "http://localhost:5202"


def grpc_addlog_with_retry(msg_uuid: str, msg: str, max_retries: int = 5, base_delay: float = 0.5):
    last_exc = None
    delay = base_delay

    for attempt in range(1, max_retries + 1):
        try:
            print(f"[facade-grpc] Attempt {attempt}/{max_retries} -> AddLog(gRPC)")
            with grpc.insecure_channel(GRPC_LOGGING_ADDR) as channel:
                stub = logging_pb2_grpc.LoggingServiceStub(channel)
                return stub.AddLog(logging_pb2.LogRequest(uuid=msg_uuid, msg=msg), timeout=2.0)
        except Exception as e:
            last_exc = e
            print(f"[facade-grpc] Attempt {attempt} failed: {e}")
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
    print(f"[facade-grpc] Received msg='{msg}', UUID={msg_uuid}")

    try:
        resp = grpc_addlog_with_retry(msg_uuid, msg)
        return jsonify({"uuid": msg_uuid, "logging_status": resp.status}), 200
    except Exception as e:
        return jsonify({"error": "logging-service gRPC unavailable after retries", "uuid": msg_uuid}), 502


@app.route("/result", methods=["GET"])
def result():
    try:
        with grpc.insecure_channel(GRPC_LOGGING_ADDR) as channel:
            stub = logging_pb2_grpc.LoggingServiceStub(channel)
            logs_resp = stub.GetLogs(logging_pb2.Empty(), timeout=2.0)
            logs_text = ", ".join(list(logs_resp.messages))
    except Exception:
        logs_text = "<logging-service gRPC unavailable>"

    try:
        msg_resp = requests.get(f"{MESSAGES_SERVICE_URL}/msg", timeout=2.0)
        msg_resp.raise_for_status()
        static_text = msg_resp.text
    except Exception:
        static_text = "<messages-service unavailable>"

    return f"{static_text}\nMessages: {logs_text}", 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5200, debug=True)
