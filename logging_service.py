import os
import uuid
import time
import signal
import requests
import hazelcast
from flask import Flask, jsonify, request

app = Flask(__name__)

INSTANCE_ID = os.getenv("INSTANCE_ID", "ls1")
PORT = int(os.getenv("PORT", "8181"))

SERVICE_NAME = os.getenv("SERVICE_NAME", "logging-service")
CONSUL_HTTP_ADDR = os.getenv("CONSUL_HTTP_ADDR", "http://consul:8500")
CONSUL_KV_PREFIX = os.getenv("CONSUL_KV_PREFIX", "lab5")

_service_id = f"{SERVICE_NAME}-{INSTANCE_ID}-{uuid.uuid4().hex[:8]}"

hz = None
msg_map = None


def wait_consul_ready(consul_http_addr: str, timeout_s: int = 60) -> None:
    deadline = time.time() + timeout_s
    last_err = None
    while time.time() < deadline:
        try:
            r = requests.get(f"{consul_http_addr}/v1/status/leader", timeout=2)
            if r.status_code == 200 and ":" in r.text:
                return
        except Exception as e:
            last_err = e
        time.sleep(1)
    raise RuntimeError(f"Consul not ready after {timeout_s}s. Last error: {last_err!r}")


def consul_kv_get_raw_retry(consul_http_addr: str, key: str, timeout_s: int = 60) -> str:
    deadline = time.time() + timeout_s
    last_err = None
    url = f"{consul_http_addr}/v1/kv/{key}?raw"
    while time.time() < deadline:
        try:
            r = requests.get(url, timeout=5)
            if r.status_code == 200:
                return r.text.strip()
            if r.status_code in (404, 500, 503):
                time.sleep(1)
                continue
            r.raise_for_status()
        except Exception as e:
            last_err = e
            time.sleep(1)
    raise RuntimeError(f"KV '{key}' not available after {timeout_s}s. Last error: {last_err!r}")


def consul_register_retry(timeout_s: int = 60) -> None:
    hostname = os.getenv("HOSTNAME", "")
    payload = {
        "ID": _service_id,
        "Name": SERVICE_NAME,
        "Address": hostname,
        "Port": PORT,
        "Check": {
            "HTTP": f"http://{hostname}:{PORT}/health",
            "Interval": "5s",
            "Timeout": "2s",
            "DeregisterCriticalServiceAfter": "30s",
        },
        "Meta": {"instance": INSTANCE_ID},
    }

    deadline = time.time() + timeout_s
    last_err = None
    while time.time() < deadline:
        try:
            r = requests.put(f"{CONSUL_HTTP_ADDR}/v1/agent/service/register", json=payload, timeout=5)
            r.raise_for_status()
            print(f"[logging-service {INSTANCE_ID}] registered in Consul id={_service_id} addr={hostname}:{PORT}", flush=True)
            return
        except Exception as e:
            last_err = e
            time.sleep(1)

    raise RuntimeError(f"Consul register failed after {timeout_s}s. Last error: {last_err!r}")


def consul_deregister():
    try:
        requests.put(f"{CONSUL_HTTP_ADDR}/v1/agent/service/deregister/{_service_id}", timeout=5).raise_for_status()
        print(f"[logging-service {INSTANCE_ID}] deregistered from Consul id={_service_id}", flush=True)
    except Exception as e:
        print(f"[logging-service {INSTANCE_ID}] deregister failed: {e!r}", flush=True)


def init_hazelcast_from_consul():
    global hz, msg_map
    wait_consul_ready(CONSUL_HTTP_ADDR, timeout_s=60)

    cluster_name = consul_kv_get_raw_retry(CONSUL_HTTP_ADDR, f"{CONSUL_KV_PREFIX}/hazelcast/cluster_name", timeout_s=60)
    members_raw = consul_kv_get_raw_retry(CONSUL_HTTP_ADDR, f"{CONSUL_KV_PREFIX}/hazelcast/members", timeout_s=60)
    map_name = consul_kv_get_raw_retry(CONSUL_HTTP_ADDR, f"{CONSUL_KV_PREFIX}/hazelcast/map_name", timeout_s=60)

    members = [x.strip() for x in members_raw.split(",") if x.strip()]
    print(f"[logging-service {INSTANCE_ID}] Hazelcast from Consul: cluster={cluster_name} members={members} map={map_name}", flush=True)

    hz = hazelcast.HazelcastClient(cluster_name=cluster_name, cluster_members=members)
    msg_map = hz.get_map(map_name).blocking()


@app.get("/health")
def health():
    return jsonify({"status": "ok", "instance": INSTANCE_ID})


@app.post("/log")
def add_log():
    data = request.get_json(silent=True) or {}
    msg = data.get("msg")
    msg_id = data.get("id") or str(uuid.uuid4())

    if not msg:
        return jsonify({"error": "Field 'msg' is required"}), 400

    msg_map.put(msg_id, msg)
    print(f"[logging-service {INSTANCE_ID}] PUT id={msg_id} msg={msg}", flush=True)
    return jsonify({"status": "ok", "id": msg_id, "stored_by": INSTANCE_ID}), 200


@app.get("/logs")
def get_all_logs():
    keys = msg_map.key_set()
    items = [{"id": k, "msg": msg_map.get(k)} for k in keys]
    print(f"[logging-service {INSTANCE_ID}] GET /logs -> {len(items)} items", flush=True)
    return jsonify({"count": len(items), "items": items, "served_by": INSTANCE_ID}), 200


def _shutdown(sig, frame):
    consul_deregister()
    try:
        if hz is not None:
            hz.shutdown()
    finally:
        os._exit(0)


if __name__ == "__main__":
    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    init_hazelcast_from_consul()
    consul_register_retry(timeout_s=60)

    app.run(host="0.0.0.0", port=PORT, debug=False, use_reloader=False)
