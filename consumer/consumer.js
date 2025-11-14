const { Kafka } = require('kafkajs');
const { SchemaRegistry } = require('@kafkajs/confluent-schema-registry');

// Configuration
const KAFKA_BROKER = 'localhost:29092';
const SCHEMA_REGISTRY_URL = 'http://localhost:8081';
const CONSUMER_GROUP = 'cdc-consumer-group';
const TOPICS = ['cdc.public.customers', 'cdc.public.orders', 'cdc.public.order_items'];

// Initialize Kafka
const kafka = new Kafka({
  clientId: 'cdc-consumer',
  brokers: [KAFKA_BROKER],
});

// Initialize Schema Registry
const registry = new SchemaRegistry({ host: SCHEMA_REGISTRY_URL });

// Create consumer
const consumer = kafka.consumer({ groupId: CONSUMER_GROUP });

async function run() {
  try {
    // Connect consumer
    await consumer.connect();
    console.log('✅ Connected to Kafka');

    // Subscribe to topics
    await consumer.subscribe({ topics: TOPICS, fromBeginning: true });
    console.log(`✅ Subscribed to topics: ${TOPICS.join(', ')}`);

    // Consume messages
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        try {
          // Decode Avro key
          const key = message.key 
            ? await registry.decode(message.key)
            : null;

          // Decode Avro value
          const value = message.value
            ? await registry.decode(message.value)
            : null;

          // Parse the message
          console.log('\n' + '='.repeat(80));
          console.log(`📨 Received CDC Event`);
          console.log('='.repeat(80));
          console.log(`Topic:     ${topic}`);
          console.log(`Partition: ${partition}`);
          console.log(`Offset:    ${message.offset}`);
          console.log(`Timestamp: ${new Date(parseInt(message.timestamp)).toISOString()}`);
          
          if (key) {
            console.log('\n🔑 Key:');
            console.log(JSON.stringify(key, null, 2));
          }
          
          if (value) {
            console.log('\n📦 Value:');
            console.log(JSON.stringify(value, null, 2));
            
            // Extract operation type if available
            if (value.__op) {
              const opMap = {
                'c': '➕ CREATE',
                'u': '✏️  UPDATE',
                'd': '🗑️  DELETE',
                'r': '📖 READ (snapshot)'
              };
              console.log(`\n⚡ Operation: ${opMap[value.__op] || value.__op}`);
            }
          }
          
          console.log('='.repeat(80) + '\n');
        } catch (error) {
          console.error('❌ Error processing message:', error);
          console.log('Raw message:', {
            key: message.key?.toString('hex'),
            value: message.value?.toString('hex')
          });
        }
      },
    });
  } catch (error) {
    console.error('❌ Error:', error);
    process.exit(1);
  }
}

// Handle graceful shutdown
const shutdown = async () => {
  console.log('\n👋 Shutting down consumer...');
  await consumer.disconnect();
  process.exit(0);
};

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

// Start the consumer
console.log('🚀 Starting CDC Consumer...');
console.log(`📡 Kafka Broker: ${KAFKA_BROKER}`);
console.log(`📋 Schema Registry: ${SCHEMA_REGISTRY_URL}`);
console.log(`👥 Consumer Group: ${CONSUMER_GROUP}\n`);

run().catch(console.error);
