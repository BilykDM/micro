import os
import uuid
import hazelcast
from flask import Flask, jsonify, request

app = Flask(__name__)

INSTANCE_ID = os.getenv("INSTANCE_ID", "ls1")
HZ_ADDRESS = os.getenv("HZ_ADDRESS", "127.0.0.1:5701")
HZ_CLUSTER = os.getenv("HZ_CLUSTER_NAME", "dev")
HZ_MAP_NAME = os.getenv("HZ_MAP_NAME", "messages")

hz = hazelcast.HazelcastClient(
    cluster_name=HZ_CLUSTER,
    cluster_members=[HZ_ADDRESS],
)

msg_map = hz.get_map(HZ_MAP_NAME).blocking()

@app.get("/health")
def health():
    return jsonify({"status": "ok", "instance": INSTANCE_ID, "hz": HZ_ADDRESS})

@app.post("/log")
def add_log():
    data = request.get_json(silent=True) or {}
    msg = data.get("msg")
    msg_id = data.get("id") or str(uuid.uuid4())

    if not msg:
        return jsonify({"error": "Field 'msg' is required"}), 400

    msg_map.put(msg_id, msg)


    print(f"[logging-service {INSTANCE_ID}] PUT id={msg_id} msg={msg} (hz={HZ_ADDRESS})", flush=True)
    return jsonify({"status": "ok", "id": msg_id, "stored_by": INSTANCE_ID}), 200

@app.get("/logs")
def get_all_logs():
    keys = msg_map.key_set()
    items = [{"id": k, "msg": msg_map.get(k)} for k in keys]
    print(f"[logging-service {INSTANCE_ID}] GET /logs -> {len(items)} items (hz={HZ_ADDRESS})", flush=True)
    return jsonify({"count": len(items), "items": items, "served_by": INSTANCE_ID}), 200

if __name__ == "__main__":
    port = int(os.getenv("PORT", "8181"))
    app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)
