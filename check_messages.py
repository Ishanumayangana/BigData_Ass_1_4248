import time
from confluent_kafka import avro
from confluent_kafka.avro import AvroConsumer

# Avro schema
value_schema = avro.load('order.avsc')

# Consumer configuration for checking messages
consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'schema.registry.url': 'http://localhost:8082',
    'group.id': 'check-consumer-group',  # Different group to not interfere
    'auto.offset.reset': 'earliest'
}

consumer = AvroConsumer(consumer_config, reader_value_schema=value_schema)

def check_orders_topic(limit=None):
    """
    Read and display all messages from orders topic
    Note: Running average is calculated by the main consumer, not here.
    This script only displays what messages are in the topic.
    
    Args:
        limit: Maximum number of messages to read (None = all messages)
    """
    consumer.subscribe(['orders'])
    
    count = 0
    messages = []
    
    print("\n" + "="*70)
    print("📊 ORDERS TOPIC MESSAGES")
    print("="*70 + "\n")
    print("Reading messages from 'orders' topic...")
    print("Note: Running average is calculated by consumer.py\n")
    
    # Read messages for a few seconds
    timeout = time.time() + 5  # 5 seconds timeout
    
    while True:
        if limit and count >= limit:
            break
        if time.time() > timeout and count > 0:
            break
            
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"❌ Error: {msg.error()}")
            continue
        
        order = msg.value()
        count += 1
        
        # Determine message type
        order_id = int(order['orderId'])
        if order_id % 7 == 0:
            status = "⚠ PERMANENT FAIL"
        elif order_id % 5 == 0:
            status = "⏳ TEMP FAIL"
        else:
            status = "✓ SUCCESS"
        
        messages.append(order)
        
        print(f"#{count:3d} | Order: {order['orderId']:6s} | "
              f"Product: {order['product']:10s} | "
              f"Price: ${order['price']:7.2f} | "
              f"{status}")
    
    consumer.close()
    
    print("\n" + "="*70)
    print(f"📈 SUMMARY")
    print("="*70)
    print(f"Total Messages in Topic: {count}")
    if count > 0:
        total = sum(m['price'] for m in messages)
        print(f"Total Price Sum: ${total:.2f}")
        print(f"Average Price: ${total/count:.2f}")
    print("\nNote: To see RUNNING AVERAGE calculation, check consumer.py output")
    print("="*70 + "\n")

def check_dlq_messages(limit=None):
    """
    Read messages from Dead Letter Queue
    
    Args:
        limit: Maximum number of messages to read (None = all messages)
    """
    dlq_config = {
        'bootstrap.servers': 'localhost:9092',
        'schema.registry.url': 'http://localhost:8082',
        'group.id': 'check-dlq-group',
        'auto.offset.reset': 'earliest'
    }
    
    dlq_consumer = AvroConsumer(dlq_config, reader_value_schema=value_schema)
    dlq_consumer.subscribe(['orders-dlq'])
    
    print("\n" + "="*70)
    print("⚠️  DEAD LETTER QUEUE (DLQ) MESSAGES")
    print("="*70 + "\n")
    print("Reading messages from 'orders-dlq' topic...\n")
    
    count = 0
    timeout = time.time() + 5
    
    while True:
        if limit and count >= limit:
            break
        if time.time() > timeout and count > 0:
            break
            
        msg = dlq_consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"❌ Error: {msg.error()}")
            continue
        
        order = msg.value()
        count += 1
        
        print(f"#{count:3d} | Order: {order['orderId']:6s} | "
              f"Product: {order['product']:10s} | "
              f"Price: ${order['price']:7.2f}")
    
    dlq_consumer.close()
    
    print("\n" + "="*70)
    print(f"Total DLQ Messages: {count}")
    print("="*70 + "\n")

def print_usage():
    """Print usage instructions"""
    print("""
╔══════════════════════════════════════════════════════════════╗
║          Kafka Message Checker & Stats                       ║
╚══════════════════════════════════════════════════════════════╝

Usage:
  python check_messages.py orders [limit]
  python check_messages.py dlq [limit]
  python check_messages.py all [limit]

Commands:
  orders     - Show all messages in orders topic
  dlq        - Show messages in Dead Letter Queue
  all        - Show both orders and DLQ messages

Options:
  limit      - Maximum number of messages to read (optional)

Examples:
  # Check all orders in topic
  python check_messages.py orders
  
  # Check first 20 messages only
  python check_messages.py orders 20
  
  # Check DLQ messages
  python check_messages.py dlq
  
  # Check both orders and DLQ
  python check_messages.py all

Notes:
  - Running average is calculated by consumer.py (the main consumer)
  - This script only displays messages for verification
  - Uses a separate consumer group to not interfere with main consumer
  - Waits up to 5 seconds for messages
    """)

if __name__ == "__main__":
    import sys
    
    if len(sys.argv) < 2:
        print_usage()
        sys.exit(0)
    
    command = sys.argv[1].lower()
    limit = int(sys.argv[2]) if len(sys.argv) > 2 else None
    
    try:
        if command == "orders":
            check_orders_topic(limit)
        elif command == "dlq":
            check_dlq_messages(limit)
        elif command == "all":
            check_orders_topic(limit)
            check_dlq_messages(limit)
        else:
            print(f"❌ Unknown command: {command}")
            print_usage()
            sys.exit(1)
    except KeyboardInterrupt:
        print("\n\n⚠️  Interrupted by user")
    except Exception as e:
        print(f"\n❌ Error: {e}")
        sys.exit(1)
