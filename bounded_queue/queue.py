import threading
import time
import hazelcast

def get_client():
    return hazelcast.HazelcastClient(
        cluster_name="lab2",
        cluster_members=["127.0.0.1:5701", "127.0.0.1:5702", "127.0.0.1:5703"]
    )


def queue_producer(start_consuming):
    client = get_client()
    q = client.get_queue("queue").blocking() 
    q.destroy()
    time.sleep(1)
    q = client.get_queue("queue").blocking()
    
    for i in range(1, 21):
        current_size = q.size()
        if current_size >= 10:
            print(f"[Producer] Queue is full (size: {current_size})")
        q.put(i) 
        print(f"[Producer] Added({i})")
        
        if i == 5:
            start_consuming.set()
        
        time.sleep(0.2)
        
    q.put(-1)
    client.shutdown()

def queue_consumer(name, start_consuming):
    start_consuming.wait()
    
    client = get_client()
    q = client.get_queue("queue").blocking()

    while True:
        time.sleep(1.5)
        
        val = q.take()
        if val == -1:
            q.put(-1)
            break
        
        print(f"[{name}] Processed: {val}")

    client.shutdown()

def queue_test():
    start_consuming = threading.Event()

    p_thread = threading.Thread(target=queue_producer, args=(start_consuming,))
    c1_thread = threading.Thread(target=queue_consumer, args=("Consumer-A", start_consuming))
    c2_thread = threading.Thread(target=queue_consumer, args=("Consumer-B", start_consuming))
    
    p_thread.start()
    c1_thread.start()
    c2_thread.start()

    p_thread.join()
    c1_thread.join()
    c2_thread.join()
    

if __name__ == "__main__":
    queue_test()