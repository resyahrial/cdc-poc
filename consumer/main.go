package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/Shopify/sarama"
	"github.com/linkedin/goavro/v2"
)

const (
	kafkaBroker       = "localhost:29092"
	schemaRegistryURL = "http://localhost:8081"
	consumerGroup     = "cdc-go-consumer"
)

var topics = []string{
	"cdc.public.customers",
	"cdc.public.orders",
	"cdc.public.order_items",
}

// Schema cache to avoid repeated fetches
var schemaCache = make(map[string]*goavro.Codec)

// Consumer represents a Sarama consumer group consumer
type Consumer struct {
	ready chan bool
}

// Setup is run at the beginning of a new session, before ConsumeClaim
func (consumer *Consumer) Setup(sarama.ConsumerGroupSession) error {
	close(consumer.ready)
	return nil
}

// Cleanup is run at the end of a session, once all ConsumeClaim goroutines have exited
func (consumer *Consumer) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

// ConsumeClaim must start a consumer loop of ConsumerGroupClaim's Messages()
func (consumer *Consumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case message := <-claim.Messages():
			if message == nil {
				return nil
			}
			handleMessage(message)
			session.MarkMessage(message, "")

		case <-session.Context().Done():
			return nil
		}
	}
}

func getSchemaByGlobalID(globalID string) (*goavro.Codec, error) {
	// Check cache first
	if codec, ok := schemaCache[globalID]; ok {
		return codec, nil
	}

	// Fetch from Apicurio Registry using global ID
	url := fmt.Sprintf("%s/apis/registry/v2/ids/globalIds/%s", schemaRegistryURL, globalID)
	resp, err := http.Get(url)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch schema: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("schema registry returned %d: %s", resp.StatusCode, string(body))
	}

	// Apicurio returns the schema directly as a string
	schemaBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read schema response: %w", err)
	}

	// Create codec
	codec, err := goavro.NewCodec(string(schemaBytes))
	if err != nil {
		return nil, fmt.Errorf("failed to create codec: %w", err)
	}

	// Cache it
	schemaCache[globalID] = codec
	return codec, nil
}

func deserializeAvroWithGlobalID(data []byte, globalID string) (interface{}, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("empty data")
	}

	// Get codec for this schema using the global ID from headers
	codec, err := getSchemaByGlobalID(globalID)
	if err != nil {
		return nil, err
	}

	// Try deserializing directly - Apicurio headers contain the schema ID,
	// so the data might just be pure Avro without any prefix
	native, _, err := codec.NativeFromBinary(data)
	if err == nil {
		return native, nil
	}

	// If that fails, try skipping a varint prefix
	contentID, bytesRead := binary.Uvarint(data)
	if bytesRead > 0 {
		log.Printf("  Content ID from message: %d, Global ID from header: %s, trying with varint skip...", contentID, globalID)
		native, _, err2 := codec.NativeFromBinary(data[bytesRead:])
		if err2 == nil {
			return native, nil
		}
		return nil, fmt.Errorf("failed after skipping varint: %w", err2)
	}

	return nil, fmt.Errorf("failed to deserialize: %w", err)
}

func handleMessage(msg *sarama.ConsumerMessage) {
	// Print message details
	fmt.Println(strings.Repeat("=", 80))
	fmt.Println("📨 Received CDC Event")
	fmt.Println(strings.Repeat("=", 80))
	fmt.Printf("Topic:     %s\n", msg.Topic)
	fmt.Printf("Partition: %d\n", msg.Partition)
	fmt.Printf("Offset:    %d\n", msg.Offset)
	fmt.Printf("Timestamp: %s\n", msg.Timestamp.Format("2006-01-02 15:04:05"))

	// Extract global IDs from headers
	var keyGlobalID, valueGlobalID int64
	var operation string
	keyGlobalIDSet := false
	valueGlobalIDSet := false

	for _, header := range msg.Headers {
		key := string(header.Key)

		if key == "apicurio.key.globalId" && len(header.Value) == 8 {
			keyGlobalID = int64(binary.BigEndian.Uint64(header.Value))
			keyGlobalIDSet = true
		} else if key == "apicurio.value.globalId" && len(header.Value) == 8 {
			valueGlobalID = int64(binary.BigEndian.Uint64(header.Value))
			valueGlobalIDSet = true
		} else if key == "__op" {
			operation = string(header.Value)
		}
	}

	// Deserialize key if available
	if len(msg.Key) > 0 && keyGlobalIDSet {
		key, err := deserializeAvroWithGlobalID(msg.Key, fmt.Sprintf("%d", keyGlobalID))
		if err != nil {
			log.Printf("⚠️  Failed to deserialize key: %v", err)
		} else {
			fmt.Println("\n🔑 Key:")
			printJSON(key)
		}
	}

	// Deserialize value if available
	if len(msg.Value) > 0 && valueGlobalIDSet {
		value, err := deserializeAvroWithGlobalID(msg.Value, fmt.Sprintf("%d", valueGlobalID))
		if err != nil {
			log.Printf("❌ Failed to deserialize value: %v", err)
		} else {
			fmt.Println("\n📦 Value:")
			printJSON(value)

			// Extract and display operation
			if operation != "" {
				printOperation(operation)
			}
		}
	}

	fmt.Println(strings.Repeat("=", 80) + "\n")
}

func printOperation(opStr string) {
	opMap := map[string]string{
		"c": "➕ CREATE",
		"u": "✏️  UPDATE",
		"d": "🗑️  DELETE",
		"r": "📖 READ (snapshot)",
	}
	if displayOp, found := opMap[opStr]; found {
		fmt.Printf("\n⚡ Operation: %s\n", displayOp)
	} else {
		fmt.Printf("\n⚡ Operation: %s\n", opStr)
	}
}

func printJSON(data interface{}) {
	jsonBytes, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		fmt.Printf("Error marshaling to JSON: %v\n", err)
		fmt.Printf("%+v\n", data)
		return
	}
	fmt.Println(string(jsonBytes))
}

func main() {
	fmt.Println("🚀 Starting CDC Consumer (Sarama + Apicurio)...")
	fmt.Printf("📡 Kafka Broker: %s\n", kafkaBroker)
	fmt.Printf("🔐 Schema Registry: %s\n", schemaRegistryURL)
	fmt.Printf("👥 Consumer Group: %s\n", consumerGroup)
	fmt.Printf("📌 Topics: %s\n\n", strings.Join(topics, ", "))

	// Sarama configuration
	config := sarama.NewConfig()
	config.Version = sarama.V2_8_0_0
	config.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin
	config.Consumer.Offsets.Initial = sarama.OffsetOldest

	// Create consumer group
	consumerGroup, err := sarama.NewConsumerGroup([]string{kafkaBroker}, consumerGroup, config)
	if err != nil {
		log.Fatalf("❌ Error creating consumer group: %v", err)
	}
	defer consumerGroup.Close()

	// Create consumer
	consumer := &Consumer{
		ready: make(chan bool),
	}

	// Setup signal handling
	ctx, cancel := context.WithCancel(context.Background())
	sigterm := make(chan os.Signal, 1)
	signal.Notify(sigterm, syscall.SIGINT, syscall.SIGTERM)

	// Start consuming
	go func() {
		for {
			if err := consumerGroup.Consume(ctx, topics, consumer); err != nil {
				log.Printf("❌ Error from consumer: %v", err)
			}
			// check if context was cancelled, signaling that the consumer should stop
			if ctx.Err() != nil {
				return
			}
			consumer.ready = make(chan bool)
		}
	}()

	<-consumer.ready
	fmt.Println("✅ Consumer is ready and listening for messages...")

	// Wait for interrupt signal
	<-sigterm
	fmt.Println("\n👋 Shutting down consumer...")
	cancel()

	fmt.Println("✅ Consumer closed")
}
