import json
import os
from flask import Flask, jsonify

app = Flask(__name__)

CONFIG_PATH = os.getenv("CONFIG_PATH", "services.json")

def load_registry():
    try:
        with open(CONFIG_PATH, "r") as f:
            return json.load(f)
    except Exception as e:
        print(f"[config-server] Failed to load config: {e}")
        return {}

@app.get("/services/<name>")
def get_service(name: str):
    registry = load_registry()
    instances = registry.get(name, [])
    return jsonify({
        "service": name,
        "instances": instances
    })

@app.get("/health")
def health():
    return jsonify({"status": "ok"})

@app.get("/dump")
def dump():
    return jsonify(load_registry())

if __name__ == "__main__":
    port = int(os.getenv("PORT", "5200"))
    print(f"[config-server] Using config file: {CONFIG_PATH}")
    app.run(host="0.0.0.0", port=port, debug=True)
