from confluent_kafka import Producer
import uuid
import json



def delivery_report(err, msg):
    if err:
        print(f"Delivery repport error: {err}")
    else:
        print(f"Delivery report successful {msg.value().decode('utf-8')}")
        print(f"Delivered to {msg.topic()}, partition {msg.partition()} at offset {msg.offset()}")

producer = Producer(
    {
        'bootstrap.servers': 'localhost:9092'
    }
)

order = {
    "order_id": str(uuid.uuid4()),
    "user": "Magnus",
    "item": "banana bread",
    "quantity": "3"
}

value = json.dumps(order).encode('utf-8')
producer.produce(
    topic="orders",
    value=value,
    callback=delivery_report,
)
producer.flush()