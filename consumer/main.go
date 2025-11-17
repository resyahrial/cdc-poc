package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/Shopify/sarama"
	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill-kafka/v2/pkg/kafka"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/linkedin/goavro/v2"
	"github.com/riferrei/srclient"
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

type MessageHandler struct {
	schemaRegistry *srclient.SchemaRegistryClient
	codecs         map[int]*goavro.Codec
}

func NewMessageHandler() *MessageHandler {
	return &MessageHandler{
		schemaRegistry: srclient.CreateSchemaRegistryClient(schemaRegistryURL),
		codecs:         make(map[int]*goavro.Codec),
	}
}

func (h *MessageHandler) getCodec(schemaID int) (*goavro.Codec, error) {
	if codec, ok := h.codecs[schemaID]; ok {
		return codec, nil
	}

	schema, err := h.schemaRegistry.GetSchema(schemaID)
	if err != nil {
		return nil, fmt.Errorf("failed to get schema: %w", err)
	}

	codec, err := goavro.NewCodec(schema.Schema())
	if err != nil {
		return nil, fmt.Errorf("failed to create codec: %w", err)
	}

	h.codecs[schemaID] = codec
	return codec, nil
}

func (h *MessageHandler) deserializeAvro(data []byte) (interface{}, error) {
	if len(data) < 5 {
		return nil, fmt.Errorf("message too short")
	}

	// Skip magic byte (first byte)
	schemaID := int(data[1])<<24 | int(data[2])<<16 | int(data[3])<<8 | int(data[4])

	codec, err := h.getCodec(schemaID)
	if err != nil {
		return nil, err
	}

	// Deserialize the actual data (skip first 5 bytes: magic byte + schema ID)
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
		msg.Context().Value("raw_key")
		msg.SetContext(context.WithValue(msg.Context(), "raw_key", kafkaMsg.Key))
	}

	return msg, nil
}

func (h *MessageHandler) HandleMessage(msg *message.Message) error {
	topic := msg.Metadata.Get("topic")
	partition := msg.Metadata.Get("partition")
	offset := msg.Metadata.Get("offset")

	// Deserialize key from context
	var key interface{}
	if rawKey, ok := msg.Context().Value("raw_key").([]byte); ok && len(rawKey) > 5 {
		k, err := h.deserializeAvro(rawKey)
		if err != nil {
			log.Printf("⚠️  Failed to deserialize key: %v", err)
		} else {
			key = k
		}
	}

	// Deserialize value
	var value interface{}
	if len(msg.Payload) > 0 {
		v, err := h.deserializeAvro(msg.Payload)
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

		// Display the value based on topic
		if valueMap, ok := value.(map[string]interface{}); ok {
			switch topic {
			case "cdc.public.customers":
				printCustomer(valueMap)
			case "cdc.public.orders":
				printOrder(valueMap)
			case "cdc.public.order_items":
				printOrderItem(valueMap)
			default:
				printJSON(value)
			}

			// Extract operation type if available
			if op, exists := valueMap["__op"]; exists {
				printOperation(op)
			}
		} else {
			printJSON(value)
		}
	}

	fmt.Println(strings.Repeat("=", 80) + "\n")
	return nil
}

func printCustomer(data map[string]interface{}) {
	fmt.Printf("Customer {\n")
	if id, ok := data["id"]; ok {
		fmt.Printf("  ID:         %v\n", id)
	}
	if name, ok := data["name"]; ok {
		fmt.Printf("  Name:       %v\n", name)
	}
	if email, ok := data["email"]; ok {
		fmt.Printf("  Email:      %v\n", email)
	}
	if createdAt, ok := data["created_at"]; ok {
		fmt.Printf("  Created At: %v\n", createdAt)
	}
	if updatedAt, ok := data["updated_at"]; ok {
		fmt.Printf("  Updated At: %v\n", updatedAt)
	}
	fmt.Printf("}\n")
}

func printOrder(data map[string]interface{}) {
	fmt.Printf("Order {\n")
	if id, ok := data["id"]; ok {
		fmt.Printf("  ID:           %v\n", id)
	}
	if customerId, ok := data["customer_id"]; ok {
		fmt.Printf("  Customer ID:  %v\n", customerId)
	}
	if totalAmount, ok := data["total_amount"]; ok {
		fmt.Printf("  Total Amount: %.2f\n", totalAmount)
	}
	if status, ok := data["status"]; ok {
		fmt.Printf("  Status:       %v\n", status)
	}
	if createdAt, ok := data["created_at"]; ok {
		fmt.Printf("  Created At:   %v\n", createdAt)
	}
	if updatedAt, ok := data["updated_at"]; ok {
		fmt.Printf("  Updated At:   %v\n", updatedAt)
	}
	fmt.Printf("}\n")
}

func printOrderItem(data map[string]interface{}) {
	fmt.Printf("OrderItem {\n")
	if id, ok := data["id"]; ok {
		fmt.Printf("  ID:           %v\n", id)
	}
	if orderId, ok := data["order_id"]; ok {
		fmt.Printf("  Order ID:     %v\n", orderId)
	}
	if productName, ok := data["product_name"]; ok {
		fmt.Printf("  Product Name: %v\n", productName)
	}
	if quantity, ok := data["quantity"]; ok {
		fmt.Printf("  Quantity:     %v\n", quantity)
	}
	if price, ok := data["price"]; ok {
		fmt.Printf("  Price:        %.2f\n", price)
	}
	if createdAt, ok := data["created_at"]; ok {
		fmt.Printf("  Created At:   %v\n", createdAt)
	}
	fmt.Printf("}\n")
}

func printOperation(op interface{}) {
	opStr := fmt.Sprintf("%v", op)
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
	fmt.Printf("📋 Schema Registry: %s\n", schemaRegistryURL)
	fmt.Printf("👥 Consumer Group: %s\n", consumerGroup)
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

	// Create message handler
	handler := NewMessageHandler()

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
			handler.HandleMessage,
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
