import time
from confluent_kafka import avro
from confluent_kafka.avro import AvroConsumer

# Avro schema
value_schema = avro.load('order.avsc')

# Consumer configuration
consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'schema.registry.url': 'http://localhost:8082',
    'group.id': 'order-consumer-group',
    'auto.offset.reset': 'earliest'
}

consumer = AvroConsumer(consumer_config, reader_value_schema=value_schema)

# DLQ producer
dlq_producer_config = {
    'bootstrap.servers': 'localhost:9092',
    'schema.registry.url': 'http://localhost:8082'
}
dlq_producer = avro.AvroProducer(dlq_producer_config, default_value_schema=value_schema)

# Running average state
total_price = 0.0
count = 0

def calculate_running_average(price):
    global total_price, count
    total_price += price
    count += 1
    return total_price / count

def process_message(message):
    # Custom failure logic based on orderId for demonstration
    order_id = int(message['orderId'])
    
    # Permanent failures: every 7th order (e.g., 1007, 1014, 1021...)
    # Check permanent FIRST to avoid confusion with temporary
    if order_id % 7 == 0:
        raise Exception("Permanent failure")
    
    # Temporary failures: every 5th order (e.g., 1005, 1010, 1015...)
    # But exclude those divisible by 7 (already handled above)
    if order_id % 5 == 0:
        raise Exception("Temporary failure")
    
    # Process: calculate running average
    avg = calculate_running_average(message['price'])
    print(f"✓ Processed: {message}")
    print(f"   💰 Running Average of Prices: ${avg:.2f}")

def retry_with_backoff(func, message, max_retries=3):
    for attempt in range(max_retries):
        try:
            func(message)
            return
        except Exception as e:
            if "Permanent" in str(e):
                # Send to DLQ immediately for permanent failures
                dlq_producer.produce(topic='orders-dlq', value=message)
                dlq_producer.flush()
                print(f"⚠ PERMANENT FAILURE - Sent to DLQ: {message}")
                return
            # Temporary failure - retry with backoff
            print(f"⏳ Retry {attempt + 1}/{max_retries} failed: {e}")
            time.sleep(2 ** attempt)  # Exponential backoff: 1s, 2s, 4s
    
    # After max retries, send to DLQ
    dlq_producer.produce(topic='orders-dlq', value=message)
    dlq_producer.flush()
    print(f"❌ Max retries exceeded - Sent to DLQ: {message}")

def consume_orders():
    consumer.subscribe(['orders'])
    print("🚀 Consumer started. Waiting for messages...")
    print("📊 Real-time Running Average will be calculated and displayed\n")
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue
        retry_with_backoff(process_message, msg.value())

if __name__ == "__main__":
    consume_orders()