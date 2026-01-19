import os
import threading
import time
from typing import Any, Dict, List

import hazelcast
from flask import Flask, jsonify

app = Flask(__name__)

INSTANCE_ID = os.getenv("INSTANCE_ID", "ms1")

HZ_MQ_CLUSTER = os.getenv("HZ_MQ_CLUSTER_NAME", "mq")
HZ_MQ_MEMBERS = [
    x.strip() for x in os.getenv("HZ_MQ_MEMBERS", "hz-mq-1:5701,hz-mq-2:5701").split(",") if x.strip()
]
HZ_QUEUE_NAME = os.getenv("HZ_QUEUE_NAME", "mq")

# In-memory store for consumed messages
_messages: List[Dict[str, Any]] = []
_lock = threading.Lock()
_stop = threading.Event()

hz_mq = hazelcast.HazelcastClient(
    cluster_name=HZ_MQ_CLUSTER,
    cluster_members=HZ_MQ_MEMBERS,
)
queue = hz_mq.get_queue(HZ_QUEUE_NAME).blocking()


def consumer_loop():
    print(f"[messages-service {INSTANCE_ID}] Consumer started (cluster={HZ_MQ_CLUSTER} members={HZ_MQ_MEMBERS} queue={HZ_QUEUE_NAME})")
    while not _stop.is_set():
        try:
            item = queue.take()  # blocks until an item is available
            print(f"[messages-service {INSTANCE_ID}] Consumed: {item}", flush=True)
            with _lock:
                _messages.append(item)
            if isinstance(item, dict):
                print(f"[messages-service {INSTANCE_ID}] CONSUME id={item.get('id')} msg={item.get('msg')}", flush=True)
            else:
                print(f"[messages-service {INSTANCE_ID}] CONSUME raw={item!r}", flush=True)
        except Exception as e:
            # if cluster is temporarily unavailable, wait and retry
            print(f"[messages-service {INSTANCE_ID}] consumer error: {repr(e)}")
            time.sleep(0.5)


_consumer_thread = threading.Thread(target=consumer_loop, daemon=True)
_consumer_thread.start()


@app.get("/health")
def health():
    with _lock:
        cnt = len(_messages)
    return jsonify({"status": "ok", "instance": INSTANCE_ID, "count": cnt, "queue": HZ_QUEUE_NAME})


@app.get("/messages")
def get_messages():
    with _lock:
        items = list(_messages)
    return jsonify({"count": len(items), "items": items, "served_by": INSTANCE_ID})


if __name__ == "__main__":
    port = int(os.getenv("PORT", "5102"))
    app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)
