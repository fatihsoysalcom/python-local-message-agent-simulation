import threading
import queue
import time
import random

# Queue for messages from producers to the agent
producer_to_agent_queue = queue.Queue()
# Queue for messages from the agent to consumers
agent_to_consumer_queue = queue.Queue()

class Producer(threading.Thread):
    def __init__(self, name, message_count=5):
        super().__init__()
        self.name = name
        self.message_count = message_count

    def run(self):
        for i in range(self.message_count):
            message = f"[{self.name}] Message {i+1}"
            print(f"Producer {self.name}: Sending '{message}'")
            # Producers put messages into the agent's input queue
            producer_to_agent_queue.put(message)
            time.sleep(random.uniform(0.1, 0.5))
        print(f"Producer {self.name}: Finished sending messages.")

class HermesAgent(threading.Thread):
    def __init__(self, name="HermesAgent"):
        super().__init__()
        self.name = name
        self._stop_event = threading.Event()

    def run(self):
        print(f"{self.name}: Starting to process messages...")
        while not self._stop_event.is_set() or not producer_to_agent_queue.empty():
            try:
                # The agent receives messages from producers
                raw_message = producer_to_agent_queue.get(timeout=0.1)
                # Simulate processing or adding metadata, as a real agent would
                processed_message = {
                    "original_message": raw_message,
                    "processed_by_agent": self.name,
                    "timestamp": time.time(),
                    "status": "delivered"
                }
                print(f"{self.name}: Processed '{raw_message}' -> forwarding.")
                # The agent forwards processed messages to consumers
                agent_to_consumer_queue.put(processed_message)
                producer_to_agent_queue.task_done()
            except queue.Empty:
                if self._stop_event.is_set():
                    break # Exit if stopped and queue is empty
                time.sleep(0.1) # Wait a bit if queue is empty
        print(f"{self.name}: Shutting down.")

    def stop(self):
        self._stop_event.set()

class Consumer(threading.Thread):
    def __init__(self, name):
        super().__init__()
        self.name = name
        self._stop_event = threading.Event()

    def run(self):
        print(f"Consumer {self.name}: Starting to receive messages...")
        while not self._stop_event.is_set() or not agent_to_consumer_queue.empty():
            try:
                # Consumers receive messages from the agent
                message = agent_to_consumer_queue.get(timeout=0.1)
                print(f"Consumer {self.name}: Received '{message['original_message']}' (Processed by: {message['processed_by_agent']})")
                agent_to_consumer_queue.task_done()
            except queue.Empty:
                if self._stop_event.is_set():
                    break # Exit if stopped and queue is empty
                time.sleep(0.1) # Wait a bit if queue is empty
        print(f"Consumer {self.name}: Shutting down.")

    def stop(self):
        self._stop_event.set()

if __name__ == "__main__":
    print("--- Starting Local Hermes Agent Simulation ---")

    # Initialize and start the simulated Hermes Agent
    hermes_agent = HermesAgent()
    hermes_agent.start()

    # Initialize and start producers
    producer1 = Producer("P1", message_count=3)
    producer2 = Producer("P2", message_count=2)
    producer1.start()
    producer2.start()

    # Initialize and start consumers
    consumer1 = Consumer("C1")
    consumer2 = Consumer("C2")
    consumer1.start()
    consumer2.start()

    # Wait for all producers to finish sending their messages
    producer1.join()
    producer2.join()

    # Wait for all messages in both queues to be processed
    # This ensures the agent and consumers don't stop prematurely
    producer_to_agent_queue.join()
    agent_to_consumer_queue.join()

    # Gracefully stop the agent and consumers
    hermes_agent.stop()
    consumer1.stop()
    consumer2.stop()

    hermes_agent.join()
    consumer1.join()
    consumer2.join()

    print("--- Local Hermes Agent Simulation Finished ---")