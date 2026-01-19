from flask import Flask, request, jsonify

app = Flask(__name__)

messages_store = {}


@app.route("/log", methods=["POST"])
def add_log():
    data = request.get_json()
    if not data or "uuid" not in data or "msg" not in data:
        return jsonify({"error": "Invalid payload, expected {'uuid', 'msg'}"}), 400

    uuid = data["uuid"]
    msg = data["msg"]

    messages_store[uuid] = msg


    print(f"[logging-service] Received: UUID={uuid}, msg={msg}")

    return jsonify({"status": "ok"}), 200


@app.route("/log", methods=["GET"])
def get_logs():
    all_msgs = list(messages_store.values())
    joined = ", ".join(all_msgs)
    print(f"[logging-service] Returning messages: {joined}")
    return joined, 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5101, debug=True)
