# Kafka Order Processing System with Avro Serialization

A comprehensive Kafka-based order processing system that demonstrates real-time message streaming, Avro serialization, retry logic, and Dead Letter Queue (DLQ) handling.

## 📋 Features

✅ **Avro Serialization**: All messages use Avro schema for efficient serialization  
✅ **Real-time Aggregation**: Calculates running average of order prices  
✅ **Retry Logic**: Implements exponential backoff for temporary failures  
✅ **Dead Letter Queue (DLQ)**: Handles permanently failed messages  
✅ **Docker-based Setup**: Easy deployment with Docker Compose  
✅ **Kafka UI**: Built-in web interface for monitoring

## 🛠️ Technology Stack

- **Python 3.x**: Producer and consumer implementation
- **Apache Kafka**: Message broker
- **Schema Registry**: Avro schema management
- **Docker & Docker Compose**: Container orchestration
- **confluent-kafka**: Kafka client library with Avro support

## 📊 Order Message Schema

Each order message follows this Avro schema (`order.avsc`):

```json
{
  "type": "record",
  "name": "Order",
  "fields": [
    {"name": "orderId", "type": "string"},
    {"name": "product", "type": "string"},
    {"name": "price", "type": "float"}
  ]
}
```

## 🚀 Quick Start

### Prerequisites

- Python 3.8 or higher
- Docker and Docker Compose
- Git

### Installation

1. **Clone the repository**
   ```bash
   git clone <your-repository-url>
   cd Ishan-Kafka
   ```

2. **Create and activate virtual environment**
   
   Using `uv` (recommended):
   ```bash
   pip install uv
   uv venv _kafka_ishan
   
   # Activate (Windows PowerShell)
   _kafka_ishan\Scripts\activate
   
   # Activate (Windows CMD)
   _kafka_ishan\Scripts\activate.bat
   
   # Activate (Linux/Mac)
   source _kafka_ishan/bin/activate
   ```

   Or using standard Python venv:
   ```bash
   python -m venv _kafka_ishan
   _kafka_ishan\Scripts\activate  # Windows
   ```

3. **Install dependencies**
   ```bash
   pip install -r requirements.txt
   ```

4. **Start Kafka infrastructure**
   ```bash
   docker compose up -d
   ```

5. **Verify services are running**
   ```bash
   docker ps
   ```
   
   You should see 4 containers running:
   - `kafka`
   - `zookeeper`
   - `schema-registry`
   - `kafka-ui`

### Running the Application

Open **three separate terminals** in the project directory:

**Terminal 1 - Producer:**
```bash
_kafka_ishan\Scripts\activate
python producer.py
```

**Terminal 2 - Consumer:**
```bash
_kafka_ishan\Scripts\activate
python consumer.py
```

**Terminal 3 - Kafka UI (Optional):**
```bash
# Access Kafka UI at: http://localhost:8080
```

## 📖 How It Works

### Producer (`producer.py`)

- Generates random order messages every 2 seconds
- Each order has:
  - `orderId`: Sequential identifier (starting from 1000)
  - `product`: Random item (Item1 to Item10)
  - `price`: Random price between $10.00 and $100.00
- Serializes messages using Avro schema
- Publishes to `orders` topic

### Consumer (`consumer.py`)

**1. Real-time Aggregation:**
- Calculates and displays the running average of all processed order prices
- Updates continuously as new orders are consumed

**2. Failure Simulation:**
- **Temporary Failures**: Orders with IDs divisible by 5 (e.g., 1005, 1010, 1015)
- **Permanent Failures**: Orders with IDs divisible by 7 (e.g., 1007, 1014, 1021)

**3. Retry Logic:**
- Temporary failures trigger retry with exponential backoff (1s, 2s, 4s)
- Maximum 3 retry attempts
- After max retries, message sent to DLQ

**4. Dead Letter Queue (DLQ):**
- Permanent failures → Immediate DLQ routing (`orders-dlq` topic)
- Retry exhausted → Sent to DLQ after 3 attempts

### Message Flow

```
Producer → [orders topic] → Consumer
                              ↓
                    ┌─────────┴─────────┐
                    │                   │
              Success Path         Failure Path
                    │                   │
              Running Avg        Retry (3x)
                                        │
                                  [orders-dlq]
```

## 🎯 Assignment Requirements Checklist

- ✅ **Kafka-based system** for producing and consuming order messages
- ✅ **Avro serialization** for all messages
- ✅ **Real-time aggregation**: Running average of prices
- ✅ **Retry logic**: Exponential backoff for temporary failures
- ✅ **Dead Letter Queue (DLQ)**: Handling permanently failed messages
- ✅ **Live demonstration**: Ready to run with Docker
- ✅ **Git repository**: Maintained and documented

## 📁 Project Structure

```
Ishan-Kafka/
├── producer.py              # Kafka producer with Avro serialization
├── consumer.py              # Kafka consumer with retry logic and DLQ
├── send_test_message.py     # Test script for sending custom messages
├── check_messages.py        # Check messages and verify running average
├── order.avsc               # Avro schema definition
├── docker-compose.yml       # Docker infrastructure setup
├── requirements.txt         # Python dependencies
├── README.md               # Project documentation
└── _kafka_ishan/           # Virtual environment (not in git)
```

## 🔧 Configuration

### Kafka Topics

- **`orders`**: Main topic for order messages
- **`orders-dlq`**: Dead Letter Queue for failed messages

### Service Endpoints

- **Kafka Broker**: `localhost:9092`
- **Schema Registry**: `http://localhost:8082`
- **Kafka UI**: `http://localhost:8080`
- **Zookeeper**: `localhost:2181`

## 🧪 Testing the System

### Method 1: Visual Testing (Recommended)

1. **Start all services** as described in Quick Start
2. **Observe producer output**: New orders generated every 2 seconds
3. **Monitor consumer output**:
   - ✓ Successfully processed orders with running average
   - ⏳ Retry attempts for temporary failures
   - ⚠ Permanent failures sent directly to DLQ
   - ❌ Messages sent to DLQ after max retries
4. **Check Kafka UI** at `http://localhost:8080`:
   - View topics, messages, and consumer groups
   - Inspect DLQ messages

### Method 2: Kafka Console Commands

View messages directly using Kafka's built-in tools:

```powershell
# View all messages in orders topic
docker exec -it kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic orders --from-beginning

# View messages in Dead Letter Queue
docker exec -it kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic orders-dlq --from-beginning

# List all topics
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --list

# Get topic details
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic orders
```

### Method 3: Kafka UI Web Interface

1. Open browser: `http://localhost:8080`
2. Navigate to **Topics** → **orders**
3. Click **Messages** to view live data
4. Check **orders-dlq** topic for failed messages
5. View **Consumers** tab to see consumer group status

### Method 4: Custom Test Message Sender

Use the included `send_test_message.py` script for precise testing:

**Send a single message:**
```powershell
python send_test_message.py single 1005 Laptop 999.99
```

**Send batch messages:**
```powershell
# Send 10 messages starting from ID 2000
python send_test_message.py batch 2000 10

# Send 50 messages starting from ID 3000
python send_test_message.py batch 3000 50
```

**Test specific failure scenarios:**
```powershell
# Temporary failure (ID divisible by 5)
python send_test_message.py single 1010 Mouse 25.50

# Permanent failure (ID divisible by 7)
python send_test_message.py single 1014 Keyboard 75.00

# Success case
python send_test_message.py single 1001 Monitor 199.99
```

### Method 5: Verify Messages & DLQ

Use `check_messages.py` to inspect messages in the topics:

**Check orders topic:**
```powershell
# View all messages in orders topic
python check_messages.py orders

# Check first 20 messages only
python check_messages.py orders 20
```

**Check DLQ messages:**
```powershell
python check_messages.py dlq
```

**Check everything:**
```powershell
python check_messages.py all
```

**Example output:**
```
📊 ORDERS TOPIC MESSAGES
══════════════════════════════════════════════════════════════════

#  1 | Order: 1000   | Product: Item3      | Price: $  45.67 | ✓ SUCCESS
#  2 | Order: 1001   | Product: Item7      | Price: $  78.90 | ✓ SUCCESS
#  3 | Order: 1005   | Product: Item2      | Price: $  23.45 | ⏳ TEMP FAIL

📈 SUMMARY
Total Messages in Topic: 3
Note: To see RUNNING AVERAGE calculation, check consumer.py output
```

**Important:** The running average is calculated by `consumer.py` in real-time. 
Watch the consumer terminal to see the actual running average being computed!

## 🛑 Stopping the System

1. **Stop producer and consumer**: Press `Ctrl+C` in each terminal
2. **Stop Docker services**:
   ```bash
   docker compose down
   ```
3. **Deactivate virtual environment**:
   ```bash
   deactivate
   ```

## 📦 Dependencies

See `requirements.txt` for complete list:
- `confluent-kafka[avro]==2.1.1` - Kafka client with Avro support

## 🐛 Troubleshooting

**Issue**: Schema Registry connection refused  
**Solution**: Wait 30-60 seconds after `docker compose up` for all services to initialize

**Issue**: Module not found error  
**Solution**: Ensure virtual environment is activated and dependencies installed

**Issue**: Port already in use  
**Solution**: Stop conflicting services or modify ports in `docker-compose.yml`
