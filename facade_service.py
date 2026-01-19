import os
import random
import uuid
from typing import Any, Dict, List, Optional, Tuple

import hazelcast
import requests
from flask import Flask, jsonify, request

app = Flask(__name__)

LOGGING_INSTANCES: List[str] = os.getenv(
    "LOGGING_INSTANCES",
    "http://logging-1:8181,http://logging-2:8182,http://logging-3:8183",
).split(",")

MESSAGES_INSTANCES: List[str] = os.getenv(
    "MESSAGES_INSTANCES",
    "http://messages-1:5102,http://messages-2:5103",
).split(",")

TIMEOUT = float(os.getenv("HTTP_TIMEOUT", "1.5"))

HZ_MQ_CLUSTER = os.getenv("HZ_MQ_CLUSTER_NAME", "mq")
HZ_MQ_MEMBERS = [
    x.strip() for x in os.getenv("HZ_MQ_MEMBERS", "hz-mq-1:5701,hz-mq-2:5701").split(",") if x.strip()
]
HZ_QUEUE_NAME = os.getenv("HZ_QUEUE_NAME", "mq")

hz_mq = hazelcast.HazelcastClient(
    cluster_name=HZ_MQ_CLUSTER,
    cluster_members=HZ_MQ_MEMBERS,
)
queue = hz_mq.get_queue(HZ_QUEUE_NAME).blocking()


def call_with_failover(method: str, base_urls: List[str], path: str, json_body: Optional[Dict[str, Any]] = None) -> Tuple[Optional[str], Dict[str, Any], int]:
    instances = [x.strip() for x in base_urls if x.strip()]
    if not instances:
        return None, {"error": "No instances configured"}, 503

    start = random.randrange(len(instances))
    for i in range(len(instances)):
        base = instances[(start + i) % len(instances)]
        url = f"{base}{path}"
        try:
            if method == "GET":
                resp = requests.get(url, timeout=TIMEOUT)
            else:
                resp = requests.post(url, json=json_body, timeout=TIMEOUT)
            # Normalize non-JSON errors
            try:
                payload = resp.json()
            except Exception:
                payload = {"raw": resp.text}
            return base, payload, resp.status_code
        except Exception as e:
            print(f"[facade-service] instance failed base={base} err={repr(e)}")
            continue

    return None, {"error": "All instances unavailable"}, 503


@app.get("/health")
def health():
    return jsonify(
        {
            "status": "ok",
            "logging_instances": LOGGING_INSTANCES,
            "messages_instances": MESSAGES_INSTANCES,
            "hz_mq": {"cluster": HZ_MQ_CLUSTER, "members": HZ_MQ_MEMBERS, "queue": HZ_QUEUE_NAME},
        }
    )


@app.post("/send")
def send_msg():
    """POST: put message into MQ + replicate into logging-service (as in previous lab)."""
    data = request.get_json(silent=True) or {}
    msg = data.get("msg")
    if not msg:
        return jsonify({"error": "Field 'msg' is required"}), 400

    msg_id = data.get("id") or str(uuid.uuid4())


    queue.put({"id": msg_id, "msg": msg})
    print(f"[facade-service] ENQUEUE id={msg_id} msg={msg} -> queue={HZ_QUEUE_NAME}")


    lb, log_payload, log_code = call_with_failover("POST", LOGGING_INSTANCES, "/log", json_body={"id": msg_id, "msg": msg})

    return (
        jsonify(
            {
                "id": msg_id,
                "enqueued": True,
                "selected_logging_instance": lb,
                "logging_result": log_payload,
            }
        ),
        log_code,
    )


@app.get("/read")
def read_msgs():
    """GET: return combined messages from logging-service + ONE randomly selected messages-service."""

    lb, log_payload, log_code = call_with_failover("GET", LOGGING_INSTANCES, "/logs")


    msg_instances = [x.strip() for x in MESSAGES_INSTANCES if x.strip()]
    if not msg_instances:
        return jsonify({"error": "No messages-service instances configured"}), 503

    selected = random.choice(msg_instances)
    try:
        resp = requests.get(f"{selected}/messages", timeout=TIMEOUT)
        try:
            msg_payload = resp.json()
        except Exception:
            msg_payload = {"raw": resp.text}
        msg_code = resp.status_code
    except Exception as e:
        return jsonify({"error": "Selected messages-service unavailable", "selected_messages_instance": selected, "details": repr(e)}), 503

    return (
        jsonify(
            {
                "selected_logging_instance": lb,
                "selected_messages_instance": selected,
                "logging": log_payload,
                "messages": msg_payload,
            }
        ),
        200 if (log_code == 200 and msg_code == 200) else 207,
    )


if __name__ == "__main__":
    port = int(os.getenv("PORT", "8100"))
    app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)
