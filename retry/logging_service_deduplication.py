from flask import Flask, request, jsonify

app = Flask(__name__)

messages_store = {}


@app.route("/log", methods=["POST"])
def add_log():
    data = request.get_json(silent=True) or {}
    msg_uuid = data.get("uuid")
    msg = data.get("msg")

    if not msg_uuid or msg is None:
        return jsonify({"error": "Invalid payload, expected {'uuid','msg'}"}), 400

    if msg_uuid in messages_store:
        print(f"[logging-service] DUPLICATE ignored: UUID={msg_uuid}, msg={msg}")
        return jsonify({"status": "duplicate"}), 200

    messages_store[msg_uuid] = msg
    print(f"[logging-service] STORED: UUID={msg_uuid}, msg={msg}")
    return jsonify({"status": "stored"}), 200


@app.route("/log", methods=["GET"])
def get_logs():
    all_msgs = list(messages_store.values())
    joined = ", ".join(all_msgs)
    print(f"[logging-service] Returning messages: {joined}")
    return joined, 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5101, debug=True)
