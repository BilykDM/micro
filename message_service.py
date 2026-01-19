import os
import threading
import time
import uuid
import signal
from typing import Any, Dict, List

import requests
import hazelcast
from flask import Flask, jsonify

app = Flask(__name__)

INSTANCE_ID = os.getenv("INSTANCE_ID", "ms1")
PORT = int(os.getenv("PORT", "5102"))

SERVICE_NAME = os.getenv("SERVICE_NAME", "messages-service")
CONSUL_HTTP_ADDR = os.getenv("CONSUL_HTTP_ADDR", "http://consul:8500")
CONSUL_KV_PREFIX = os.getenv("CONSUL_KV_PREFIX", "lab5")

_service_id = f"{SERVICE_NAME}-{INSTANCE_ID}-{uuid.uuid4().hex[:8]}"

_messages: List[Dict[str, Any]] = []
_lock = threading.Lock()
_stop = threading.Event()

hz = None
queue = None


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
            print(f"[messages-service {INSTANCE_ID}] registered in Consul id={_service_id} addr={hostname}:{PORT}", flush=True)
            return
        except Exception as e:
            last_err = e
            time.sleep(1)

    raise RuntimeError(f"Consul register failed after {timeout_s}s. Last error: {last_err!r}")


def consul_deregister():
    try:
        requests.put(f"{CONSUL_HTTP_ADDR}/v1/agent/service/deregister/{_service_id}", timeout=5).raise_for_status()
        print(f"[messages-service {INSTANCE_ID}] deregistered from Consul id={_service_id}", flush=True)
    except Exception as e:
        print(f"[messages-service {INSTANCE_ID}] deregister failed: {e!r}", flush=True)


def init_hazelcast_queue_from_consul():
    global hz, queue
    wait_consul_ready(CONSUL_HTTP_ADDR, timeout_s=60)

    cluster_name = consul_kv_get_raw_retry(CONSUL_HTTP_ADDR, f"{CONSUL_KV_PREFIX}/hazelcast/cluster_name", timeout_s=60)
    members_raw = consul_kv_get_raw_retry(CONSUL_HTTP_ADDR, f"{CONSUL_KV_PREFIX}/hazelcast/members", timeout_s=60)
    queue_name = consul_kv_get_raw_retry(CONSUL_HTTP_ADDR, f"{CONSUL_KV_PREFIX}/hazelcast/queue_name", timeout_s=60)

    members = [x.strip() for x in members_raw.split(",") if x.strip()]
    print(f"[messages-service {INSTANCE_ID}] Hazelcast from Consul: cluster={cluster_name} members={members} queue={queue_name}", flush=True)

    hz = hazelcast.HazelcastClient(cluster_name=cluster_name, cluster_members=members)
    queue = hz.get_queue(queue_name).blocking()


def consumer_loop():
    print(f"[messages-service {INSTANCE_ID}] Consumer started", flush=True)
    while not _stop.is_set():
        try:
            item = queue.take()
            print(f"[messages-service {INSTANCE_ID}] Consumed: {item}", flush=True)
            with _lock:
                if isinstance(item, dict):
                    _messages.append(item)
                else:
                    _messages.append({"raw": item, "ts": time.time()})
        except Exception as e:
            print(f"[messages-service {INSTANCE_ID}] consumer error: {repr(e)}", flush=True)
            time.sleep(0.5)


@app.get("/health")
def health():
    with _lock:
        cnt = len(_messages)
    return jsonify({"status": "ok", "instance": INSTANCE_ID, "count": cnt})


@app.get("/messages")
def get_messages():
    with _lock:
        items = list(_messages)
    return jsonify({"count": len(items), "items": items, "served_by": INSTANCE_ID})


def _shutdown(sig, frame):
    _stop.set()
    consul_deregister()
    try:
        if hz is not None:
            hz.shutdown()
    finally:
        os._exit(0)


if __name__ == "__main__":
    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    init_hazelcast_queue_from_consul()
    consul_register_retry(timeout_s=60)

    threading.Thread(target=consumer_loop, daemon=True).start()
    app.run(host="0.0.0.0", port=PORT, debug=False, use_reloader=False)
