import os
import random
import uuid
import time
from typing import Any, Dict, List, Optional, Tuple

import hazelcast
import requests
from flask import Flask, jsonify, request

app = Flask(__name__)

TIMEOUT = float(os.getenv("HTTP_TIMEOUT", "6"))
PORT = int(os.getenv("PORT", "8100"))

SERVICE_NAME = os.getenv("SERVICE_NAME", "facade-service")
CONSUL_HTTP_ADDR = os.getenv("CONSUL_HTTP_ADDR", "http://consul:8500")
CONSUL_KV_PREFIX = os.getenv("CONSUL_KV_PREFIX", "lab5")

_service_id = f"{SERVICE_NAME}-{uuid.uuid4().hex[:8]}"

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
    }

    deadline = time.time() + timeout_s
    last_err = None
    while time.time() < deadline:
        try:
            r = requests.put(f"{CONSUL_HTTP_ADDR}/v1/agent/service/register", json=payload, timeout=5)
            r.raise_for_status()
            print(f"[facade-service] registered in Consul id={_service_id} addr={hostname}:{PORT}", flush=True)
            return
        except Exception as e:
            last_err = e
            time.sleep(1)

    raise RuntimeError(f"Consul register failed after {timeout_s}s. Last error: {last_err!r}")


def init_hazelcast_queue_from_consul():
    global hz, queue
    wait_consul_ready(CONSUL_HTTP_ADDR, timeout_s=60)

    cluster_name = consul_kv_get_raw_retry(CONSUL_HTTP_ADDR, f"{CONSUL_KV_PREFIX}/hazelcast/cluster_name", timeout_s=60)
    members_raw = consul_kv_get_raw_retry(CONSUL_HTTP_ADDR, f"{CONSUL_KV_PREFIX}/hazelcast/members", timeout_s=60)
    queue_name = consul_kv_get_raw_retry(CONSUL_HTTP_ADDR, f"{CONSUL_KV_PREFIX}/hazelcast/queue_name", timeout_s=60)

    members = [x.strip() for x in members_raw.split(",") if x.strip()]
    print(f"[facade-service] Hazelcast from Consul: cluster={cluster_name} members={members} queue={queue_name}", flush=True)

    hz = hazelcast.HazelcastClient(cluster_name=cluster_name, cluster_members=members)
    queue = hz.get_queue(queue_name).blocking()


def discover_healthy(service_name: str) -> List[Tuple[str, int]]:
    r = requests.get(f"{CONSUL_HTTP_ADDR}/v1/health/service/{service_name}?passing=1", timeout=5)
    r.raise_for_status()
    data = r.json()
    out: List[Tuple[str, int]] = []
    for item in data:
        svc = item["Service"]
        out.append((svc["Address"], int(svc["Port"])))
    return out


def call_with_failover(
    method: str,
    service_name: str,
    path: str,
    json_body: Optional[Dict[str, Any]] = None,
) -> Tuple[Optional[str], Dict[str, Any], int]:
    instances = discover_healthy(service_name)
    if not instances:
        return None, {"error": f"No healthy instances for {service_name} in Consul"}, 503

    start = random.randrange(len(instances))
    for i in range(len(instances)):
        addr, port = instances[(start + i) % len(instances)]
        base = f"http://{addr}:{port}"
        url = f"{base}{path}"
        try:
            if method == "GET":
                resp = requests.get(url, timeout=TIMEOUT)
            else:
                resp = requests.post(url, json=json_body, timeout=TIMEOUT)

            try:
                payload = resp.json()
            except Exception:
                payload = {"raw": resp.text}

            return base, payload, resp.status_code
        except Exception as e:
            print(f"[facade-service] instance failed base={base} err={repr(e)}", flush=True)
            continue

    return None, {"error": "All instances unavailable"}, 503


@app.get("/health")
def health():
    try:
        logging = [f"http://{a}:{p}" for a, p in discover_healthy("logging-service")]
        messages = [f"http://{a}:{p}" for a, p in discover_healthy("messages-service")]
    except Exception:
        logging, messages = [], []
    return jsonify({"status": "ok", "discovered": {"logging-service": logging, "messages-service": messages}})


@app.post("/send")
def send_msg():
    data = request.get_json(silent=True) or {}
    msg = data.get("msg")
    if not msg:
        return jsonify({"error": "Field 'msg' is required"}), 400

    msg_id = data.get("id") or str(uuid.uuid4())

    queue.put({"id": msg_id, "msg": msg})
    print(f"[facade-service] ENQUEUE id={msg_id} msg={msg}", flush=True)

    lb, log_payload, log_code = call_with_failover("POST", "logging-service", "/log", json_body={"id": msg_id, "msg": msg})

    return jsonify(
        {
            "id": msg_id,
            "enqueued": True,
            "selected_logging_instance": lb,
            "logging_result": log_payload,
        }
    ), log_code


@app.get("/read")
def read_msgs():
    lb, log_payload, log_code = call_with_failover("GET", "logging-service", "/logs")

    msg_instances = discover_healthy("messages-service")
    if not msg_instances:
        return jsonify({"error": "No healthy messages-service instances in Consul"}), 503

    addr, port = random.choice(msg_instances)
    selected = f"http://{addr}:{port}"

    try:
        resp = requests.get(f"{selected}/messages", timeout=TIMEOUT)
        try:
            msg_payload = resp.json()
        except Exception:
            msg_payload = {"raw": resp.text}
        msg_code = resp.status_code
    except Exception as e:
        return jsonify({"error": "Selected messages-service unavailable", "selected_messages_instance": selected, "details": repr(e)}), 503

    return jsonify(
        {
            "selected_logging_instance": lb,
            "selected_messages_instance": selected,
            "logging": log_payload,
            "messages": msg_payload,
        }
    ), (200 if (log_code == 200 and msg_code == 200) else 207)


if __name__ == "__main__":
    init_hazelcast_queue_from_consul()
    consul_register_retry(timeout_s=60)
    app.run(host="0.0.0.0", port=PORT, debug=False, use_reloader=False)
