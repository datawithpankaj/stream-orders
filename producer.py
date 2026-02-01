from confluent_kafka import Producer
import uuid
import json
import time
import random

# Create a producer instance
producer_config = {
    'bootstrap.servers': 'localhost:9092'
}
producer = Producer(producer_config)

def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(f"Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}: {msg.value().decode('utf-8')}")

# Sample data for random generation
users = ['alice', 'bob', 'charlie', 'dave', 'eve', 'frank']
items = [
    {'name': 'laptop', 'min_price': 800, 'max_price': 2500},
    {'name': 'mouse', 'min_price': 20, 'max_price': 100},
    {'name': 'keyboard', 'min_price': 50, 'max_price': 200},
    {'name': 'monitor', 'min_price': 150, 'max_price': 800},
    {'name': 'headphones', 'min_price': 40, 'max_price': 300},
    {'name': 'webcam', 'min_price': 30, 'max_price': 150}
]

print("Starting to generate orders for 5 minutes...")
start_time = time.time()
duration = 5 * 60  # 5 minutes in seconds

try:
    while time.time() - start_time < duration:
        # Generate random order details
        selected_item = random.choice(items)
        price = round(random.uniform(selected_item['min_price'], selected_item['max_price']), 2)
        
        order = {
            'order_id': str(uuid.uuid4()),
            'user': random.choice(users),
            'item': selected_item['name'],
            'quantity': random.randint(1, 5),
            'price': price,
            'timestamp': time.time()
        }

        value = json.dumps(order).encode('utf-8')

        # Send a message to the topic
        producer.produce(
            topic='order-topic', 
            value=value,
            callback=delivery_report
        )
        
        # Poll to handle delivery reports (callbacks)
        producer.poll(0)
        
        # Sleep for a bit to simulate realistic traffic (0.5 to 2 seconds)
        time.sleep(random.uniform(0.5, 2))

except KeyboardInterrupt:
    print("Stopped by user.")

# Flush the producer to ensure all messages are sent before exiting
print("Flushing records...")
producer.flush()
print("Done.") 