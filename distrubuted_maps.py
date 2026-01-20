
import threading
import time
import hazelcast
from hazelcast.errors import HazelcastError, TargetDisconnectedError


def get_client():
    return hazelcast.HazelcastClient(
        cluster_name="lab2",
        cluster_members=["127.0.0.1:5701", "127.0.0.1:5702", "127.0.0.1:5703"]
    )

COUNTER_KEY = "key"

def distributed_maps_data_loss():
    client = get_client()
    mp = client.get_map("Distributed-map").blocking()
    mp.clear()

    for i in range(0, 1000):
        try:
            mp.set(str(i), f"val-{i}")
            if i % 100 == 0: print(i)
        except (TargetDisconnectedError, HazelcastError):
            pass
        time.sleep(0.01)
    
    client.shutdown()


def no_lock(mp, key):
    val = mp.get(key)
    mp.set(key, val + 1)

def pessimistic(mp, key):
    mp.lock(key)
    try:
        val = mp.get(key)
        mp.set(key, val + 1)
    finally:
        mp.unlock(key)

def optimistic(mp, key):
    while True:
        val = mp.get(key)
        if mp.replace_if_same(key, val, val + 1):
            break

def counter_worker(update_logic, map_name, wg):
    client = None
    try:
        client = get_client()
        mp = client.get_map(map_name).blocking()
        for _ in range(10000):
            update_logic(mp, COUNTER_KEY)
    except (TargetDisconnectedError, HazelcastError) as e:
        print(f"Error in thread: {e}")
    finally:
        if client:
            client.shutdown()
        wg.done()


class WaitGroup:
    def __init__(self, count):
        self.count = count
        self.event = threading.Event()
        self.lock = threading.Lock()
        if count <= 0:
            self.event.set()

    def done(self):
        with self.lock:
            self.count -= 1
            if self.count <= 0:
                self.event.set()

    def wait(self):
        self.event.wait() 

def run(update_logic, name):
    print(f"Starting test: {name}")
    init_client = get_client()
    mp = init_client.get_map(name).blocking()
    mp.clear()
    mp.set(COUNTER_KEY, 0)
    init_client.shutdown()

    wg = WaitGroup(3)
    start = time.time()

    for _ in range(3):
        threading.Thread(target=counter_worker, args=(update_logic, name, wg), daemon=True).start()

    wg.wait() 
    
    final_client = get_client()
    result = final_client.get_map(name).blocking().get(COUNTER_KEY)
    print(f"[{name}] Time: {time.time() - start:.2f}s | Result: {result}")
    final_client.shutdown()
   

if __name__ == "__main__":
    #distributed_maps_data_loss()

    #run(no_lock, "No-lock")
    run(optimistic, "Optimistic")
    #run(pessimistic, "Pessimistic")