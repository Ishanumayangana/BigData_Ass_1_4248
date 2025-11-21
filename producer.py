import time
import random
from confluent_kafka import avro
from confluent_kafka.avro import AvroProducer

# Avro schema
value_schema = avro.load('order.avsc')

# Producer configuration
producer_config = {
    'bootstrap.servers': 'localhost:9092',
    'schema.registry.url': 'http://localhost:8082'
}

producer = AvroProducer(producer_config, default_value_schema=value_schema)

def produce_orders():
    order_id = 1000
    while True:
        order = {
            'orderId': str(order_id),
            'product': f'Item{random.randint(1, 10)}',
            'price': round(random.uniform(10.0, 100.0), 2)
        }
        producer.produce(topic='orders', value=order)
        producer.flush()
        print(f"Produced: {order}")
        order_id += 1
        time.sleep(2)

if __name__ == "__main__":
    produce_orders()