from confluent_kafka import Producer
import json

producer_config = {
    'bootstrap.servers': 'localhost:9092'
}

producer = Producer(producer_config)

order = {
    'order_id': '12345',
    'customer_id': '67890', 
    'items': [
        {'item_id': '111', 'quantity': 2, 'price': 19.99},
        {'item_id': '222', 'quantity': 1, 'price': 9.99}
    ],
}

value = json.dumps(order).encode('utf-8')

def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed for Order {msg.key()}: {err}")
    else:
        print(f"Order {msg.key(), msg.value().decode('utf-8')} successfully produced to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")

producer.produce(topic='orders', value=value, callback=delivery_report)
producer.flush()
