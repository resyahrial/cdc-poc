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
	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill-kafka/v2/pkg/kafka"
	"github.com/ThreeDotsLabs/watermill/message"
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
var schemaCache = make(map[int]*goavro.Codec)

type MessageHandler struct{}

func getSchemaByID(schemaID int) (*goavro.Codec, error) {
	// Check cache first
	if codec, ok := schemaCache[schemaID]; ok {
		return codec, nil
	}

	// Fetch from Schema Registry
	url := fmt.Sprintf("%s/schemas/ids/%d", schemaRegistryURL, schemaID)
	resp, err := http.Get(url)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch schema: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("schema registry returned %d: %s", resp.StatusCode, string(body))
	}

	var result struct {
		Schema string `json:"schema"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("failed to decode schema response: %w", err)
	}

	// Create codec
	codec, err := goavro.NewCodec(result.Schema)
	if err != nil {
		return nil, fmt.Errorf("failed to create codec: %w", err)
	}

	// Cache it
	schemaCache[schemaID] = codec
	return codec, nil
}

func deserializeAvro(data []byte) (interface{}, error) {
	if len(data) < 5 {
		return nil, fmt.Errorf("message too short")
	}

	// First byte is magic byte (should be 0)
	if data[0] != 0 {
		return nil, fmt.Errorf("invalid magic byte: %d", data[0])
	}

	// Next 4 bytes are schema ID (big endian)
	schemaID := int(binary.BigEndian.Uint32(data[1:5]))

	// Get codec for this schema
	codec, err := getSchemaByID(schemaID)
	if err != nil {
		return nil, err
	}

	// Deserialize the data (skip first 5 bytes)
	native, _, err := codec.NativeFromBinary(data[5:])
	if err != nil {
		return nil, fmt.Errorf("failed to deserialize: %w", err)
	}

	return native, nil
}

// AvroUnmarshaler implements Watermill's Unmarshaler interface
type AvroUnmarshaler struct{}

func (u AvroUnmarshaler) Unmarshal(kafkaMsg *sarama.ConsumerMessage) (*message.Message, error) {
	msg := message.NewMessage(watermill.NewUUID(), kafkaMsg.Value)

	// Store metadata
	msg.Metadata.Set("topic", kafkaMsg.Topic)
	msg.Metadata.Set("partition", fmt.Sprintf("%d", kafkaMsg.Partition))
	msg.Metadata.Set("offset", fmt.Sprintf("%d", kafkaMsg.Offset))

	// Store the raw key bytes in the message context
	if len(kafkaMsg.Key) > 0 {
		msg.SetContext(context.WithValue(msg.Context(), "raw_key", kafkaMsg.Key))
	}

	return msg, nil
}

func handleMessage(msg *message.Message) error {
	topic := msg.Metadata.Get("topic")
	partition := msg.Metadata.Get("partition")
	offset := msg.Metadata.Get("offset")

	// Deserialize key from context
	var key interface{}
	if rawKey, ok := msg.Context().Value("raw_key").([]byte); ok && len(rawKey) > 5 {
		k, err := deserializeAvro(rawKey)
		if err != nil {
			log.Printf("⚠️  Failed to deserialize key: %v", err)
		} else {
			key = k
		}
	}

	// Deserialize value
	var value interface{}
	if len(msg.Payload) > 0 {
		v, err := deserializeAvro(msg.Payload)
		if err != nil {
			log.Printf("❌ Failed to deserialize value: %v", err)
			return nil
		}
		value = v
	}

	// Print message details
	fmt.Println(strings.Repeat("=", 80))
	fmt.Println("📨 Received CDC Event")
	fmt.Println(strings.Repeat("=", 80))
	fmt.Printf("Topic:     %s\n", topic)
	fmt.Printf("Partition: %s\n", partition)
	fmt.Printf("Offset:    %s\n", offset)
	fmt.Printf("UUID:      %s\n", msg.UUID)

	if key != nil {
		fmt.Println("\n🔑 Key:")
		printJSON(key)
	}

	if value != nil {
		fmt.Println("\n📦 Value:")
		printJSON(value)

		// Extract operation if present
		if valueMap, ok := value.(map[string]interface{}); ok {
			if op, ok := valueMap["__op"].(map[string]interface{}); ok {
				if opStr, ok := op["string"].(string); ok {
					printOperation(opStr)
				}
			}
		}
	}

	fmt.Println(strings.Repeat("=", 80) + "\n")
	return nil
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
	logger := watermill.NewStdLogger(false, false)

	fmt.Println("🚀 Starting CDC Consumer (Go with Watermill)...")
	fmt.Printf("📡 Kafka Broker: %s\n", kafkaBroker)
	fmt.Printf(" Consumer Group: %s\n", consumerGroup)
	fmt.Printf("📌 Topics: %s\n\n", strings.Join(topics, ", "))

	// Create Kafka subscriber
	subscriber, err := kafka.NewSubscriber(
		kafka.SubscriberConfig{
			Brokers:       []string{kafkaBroker},
			ConsumerGroup: consumerGroup,
			Unmarshaler:   AvroUnmarshaler{},
		},
		logger,
	)
	if err != nil {
		log.Fatalf("❌ Failed to create subscriber: %v", err)
	}

	// Create router
	router, err := message.NewRouter(message.RouterConfig{}, logger)
	if err != nil {
		log.Fatalf("❌ Failed to create router: %v", err)
	}

	// Add handlers for each topic
	for _, topic := range topics {
		router.AddNoPublisherHandler(
			fmt.Sprintf("handler_%s", topic),
			topic,
			subscriber,
			handleMessage,
		)
	}

	// Setup graceful shutdown
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	fmt.Printf("✅ Subscribed to topics: %s\n\n", strings.Join(topics, ", "))

	// Start the router
	go func() {
		if err := router.Run(ctx); err != nil {
			log.Printf("❌ Router error: %v", err)
		}
	}()

	// Wait for interrupt signal
	<-ctx.Done()
	fmt.Println("\n👋 Shutting down consumer...")

	if err := router.Close(); err != nil {
		log.Printf("❌ Error closing router: %v", err)
	}

	fmt.Println("✅ Consumer closed")
}
