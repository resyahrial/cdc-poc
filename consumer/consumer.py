from confluent_kafka import Consumer
from confluent_kafka.avro import AvroConsumer
from confluent_kafka.avro.serializer import SerializerError
import json

# Configuration
KAFKA_BROKER = 'localhost:29092'
SCHEMA_REGISTRY_URL = 'http://localhost:8081'
CONSUMER_GROUP = 'cdc-python-consumer'
TOPICS = ['cdc.public.customers', 'cdc.public.orders', 'cdc.public.order_items']

# Consumer configuration
conf = {
    'bootstrap.servers': KAFKA_BROKER,
    'group.id': CONSUMER_GROUP,
    'auto.offset.reset': 'earliest',
    'schema.registry.url': SCHEMA_REGISTRY_URL
}

# Create Avro consumer
consumer = AvroConsumer(conf)

# Subscribe to topics
consumer.subscribe(TOPICS)

print(f'🚀 Starting CDC Consumer (Python)...')
print(f'📡 Kafka Broker: {KAFKA_BROKER}')
print(f'📋 Schema Registry: {SCHEMA_REGISTRY_URL}')
print(f'👥 Consumer Group: {CONSUMER_GROUP}')
print(f'📌 Topics: {", ".join(TOPICS)}\n')

try:
    while True:
        msg = consumer.poll(timeout=1.0)
        
        if msg is None:
            continue
            
        if msg.error():
            print(f'❌ Consumer error: {msg.error()}')
            continue
            
        # Get key and value
        key = msg.key()
        value = msg.value()
        
        # Print message details
        print('\n' + '=' * 80)
        print('📨 Received CDC Event')
        print('=' * 80)
        print(f'Topic:     {msg.topic()}')
        print(f'Partition: {msg.partition()}')
        print(f'Offset:    {msg.offset()}')
        print(f'Timestamp: {msg.timestamp()}')
        
        if key:
            print('\n🔑 Key:')
            print(json.dumps(key, indent=2, default=str))
        
        if value:
            print('\n📦 Value:')
            print(json.dumps(value, indent=2, default=str))
            
            # Extract operation type if available
            if '__op' in value:
                op_map = {
                    'c': '➕ CREATE',
                    'u': '✏️  UPDATE',
                    'd': '🗑️  DELETE',
                    'r': '📖 READ (snapshot)'
                }
                op = value['__op']
                print(f'\n⚡ Operation: {op_map.get(op, op)}')
        
        print('=' * 80 + '\n')

except KeyboardInterrupt:
    print('\n👋 Shutting down consumer...')
finally:
    consumer.close()
    print('✅ Consumer closed')
