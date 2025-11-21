import sys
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

def send_message(order_id, product, price):
    """Send a single order message"""
    order = {
        'orderId': str(order_id),
        'product': product,
        'price': float(price)
    }
    producer.produce(topic='orders', value=order)
    producer.flush()
    print(f"✓ Sent: {order}")
    return order

def send_batch_messages(start_id, count):
    """Send multiple order messages"""
    print(f"\n📤 Sending {count} messages starting from ID {start_id}...\n")
    
    products = ['Item1', 'Item2', 'Item3', 'Item4', 'Item5', 
                'Item6', 'Item7', 'Item8', 'Item9', 'Item10']
    
    for i in range(count):
        order_id = start_id + i
        product = products[i % len(products)]
        price = round(10.0 + (i * 5.5), 2)  # Varying prices
        
        order = {
            'orderId': str(order_id),
            'product': product,
            'price': price
        }
        producer.produce(topic='orders', value=order)
        
        # Show what type of message this will be
        if order_id % 7 == 0:
            print(f"⚠ Sent (PERMANENT FAIL): {order}")
        elif order_id % 5 == 0:
            print(f"⏳ Sent (TEMP FAIL): {order}")
        else:
            print(f"✓ Sent (SUCCESS): {order}")
    
    producer.flush()
    print(f"\n✅ Batch complete: {count} messages sent!")

def print_usage():
    """Print usage instructions"""
    print("""
╔══════════════════════════════════════════════════════════════╗
║          Kafka Test Message Sender                           ║
╚══════════════════════════════════════════════════════════════╝

Usage:
  python send_test_message.py single <orderId> <product> <price>
  python send_test_message.py batch <startId> <count>

Examples:
  # Send a single message
  python send_test_message.py single 1005 Laptop 999.99
  
  # Send 10 messages starting from ID 2000
  python send_test_message.py batch 2000 10
  
  # Send a message that will trigger temporary failure (divisible by 5)
  python send_test_message.py single 1010 Mouse 25.50
  
  # Send a message that will trigger permanent failure (divisible by 7)
  python send_test_message.py single 1014 Keyboard 75.00

Notes:
  - Order IDs divisible by 5 → Temporary failure (retry 3x)
  - Order IDs divisible by 7 → Permanent failure (DLQ)
  - All other IDs → Success
    """)

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print_usage()
        sys.exit(1)
    
    command = sys.argv[1].lower()
    
    try:
        if command == "single":
            if len(sys.argv) != 5:
                print("❌ Error: single command requires 3 arguments")
                print("Usage: python send_test_message.py single <orderId> <product> <price>")
                sys.exit(1)
            
            order_id = sys.argv[2]
            product = sys.argv[3]
            price = sys.argv[4]
            
            print(f"\n📤 Sending single message...\n")
            send_message(order_id, product, price)
            print(f"\n✅ Message sent successfully!")
            
        elif command == "batch":
            if len(sys.argv) != 4:
                print("❌ Error: batch command requires 2 arguments")
                print("Usage: python send_test_message.py batch <startId> <count>")
                sys.exit(1)
            
            start_id = int(sys.argv[2])
            count = int(sys.argv[3])
            
            if count <= 0 or count > 1000:
                print("❌ Error: count must be between 1 and 1000")
                sys.exit(1)
            
            send_batch_messages(start_id, count)
            
        else:
            print(f"❌ Error: Unknown command '{command}'")
            print_usage()
            sys.exit(1)
            
    except ValueError as e:
        print(f"❌ Error: Invalid argument - {e}")
        print_usage()
        sys.exit(1)
    except Exception as e:
        print(f"❌ Error: {e}")
        sys.exit(1)
