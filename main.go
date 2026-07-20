package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

type TransactionRequest struct {
	FromAccountID string  `json:"from_account_id"`
	ToAccountID   string  `json:"to_account_id"`
	Amount        float64 `json:"amount"`
	ReferenceID   string  `json:"reference_id"`
}

// TransactionEvent is what gets broadcast to the dashboard for the live feed
type TransactionEvent struct {
	Type          string  `json:"type"` // "transaction"
	FromAccountID string  `json:"from_account_id"`
	ToAccountID   string  `json:"to_account_id"`
	Amount        float64 `json:"amount"`
	ReferenceID   string  `json:"reference_id"`
	Timestamp     int64   `json:"timestamp"`
}

// MetricsEvent is what gets broadcast every second for the live charts
type MetricsEvent struct {
	Type      string `json:"type"` // "metrics"
	TPS       int64  `json:"tps"`
	Timestamp int64  `json:"timestamp"`
}

var dbPool *pgxpool.Pool
var kafkaWriter *kafka.Writer
var redisClient *redis.Client

var txCounter atomic.Int64

// --- WebSocket hub: tracks every connected dashboard browser ---

type Hub struct {
	clients   map[*websocket.Conn]bool
	mu        sync.RWMutex
	broadcast chan any // The thread-safe queue preventing concurrent write panics
}

func NewHub() *Hub {
	h := &Hub{
		clients:   make(map[*websocket.Conn]bool),
		broadcast: make(chan any, 20000), // Huge buffer to handle 1,500+ TPS bursts
	}
	// Launch the dedicated background writer
	go h.run()
	return h
}

func (h *Hub) Register(conn *websocket.Conn) {
	h.mu.Lock()
	h.clients[conn] = true
	h.mu.Unlock()
}

func (h *Hub) Unregister(conn *websocket.Conn) {
	h.mu.Lock()
	if _, ok := h.clients[conn]; ok {
		delete(h.clients, conn)
		conn.Close()
	}
	h.mu.Unlock()
}

// Broadcast pushes the payload to the channel queue instead of writing directly
func (h *Hub) Broadcast(payload any) {
	select {
	case h.broadcast <- payload:
	default:
		// If buffer is perfectly full during an extreme burst, drop the frame
		// instead of blocking HTTP handlers or crashing.
	}
}

// run executes sequentially in a single thread, pulling from the queue safely.
func (h *Hub) run() {
	for payload := range h.broadcast {
		h.mu.RLock()
		for conn := range h.clients {
			if err := conn.WriteJSON(payload); err != nil {
				go h.Unregister(conn)
			}
		}
		h.mu.RUnlock()
	}
}

var hub = NewHub()

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true // allow connections from any origin
	},
}

func handleWebSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		fmt.Println("WebSocket upgrade failed:", err)
		return
	}
	hub.Register(conn)
	fmt.Println("Dashboard connected via WebSocket")

	go func() {
		defer hub.Unregister(conn)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				fmt.Println("Dashboard disconnected")
				break
			}
		}
	}()
}

func handleHealth(w http.ResponseWriter, r *http.Request) {
	err := dbPool.Ping(context.Background())
	if err != nil {
		http.Error(w, fmt.Sprintf("Database unreachable: %v", err), http.StatusInternalServerError)
		return
	}
	fmt.Fprintln(w, "Database connection is healthy")
}

func handleTransaction(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Only POST allowed", http.StatusMethodNotAllowed)
		return
	}

	var req TransactionRequest
	err := json.NewDecoder(r.Body).Decode(&req)
	if err != nil {
		http.Error(w, "Invalid JSON body", http.StatusBadRequest)
		return
	}

	messageBytes, err := json.Marshal(req)
	if err != nil {
		http.Error(w, "Could not encode message", http.StatusInternalServerError)
		return
	}

	err = kafkaWriter.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte(req.ReferenceID),
		Value: messageBytes,
	})
	if err != nil {
		fmt.Println("Failed to write to Kafka:", err)
		http.Error(w, "Could not queue transaction", http.StatusInternalServerError)
		return
	}

	// Count it for the TPS metric, and broadcast it for the live feed safely
	txCounter.Add(1)
	hub.Broadcast(TransactionEvent{
		Type:          "transaction",
		FromAccountID: req.FromAccountID,
		ToAccountID:   req.ToAccountID,
		Amount:        req.Amount,
		ReferenceID:   req.ReferenceID,
		Timestamp:     time.Now().UnixMilli(),
	})

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]string{
		"status":  "queued",
		"message": "Transaction sent to Kafka for processing",
	})
}

func handleBalance(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/accounts/")
	accountID := strings.TrimSuffix(path, "/balance")

	if accountID == "" {
		http.Error(w, "Account ID missing in URL", http.StatusBadRequest)
		return
	}

	key := fmt.Sprintf("balance:%s", accountID)
	value, err := redisClient.Get(context.Background(), key).Result()
	if err == redis.Nil {
		http.Error(w, "No balance found for this account yet", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, fmt.Sprintf("Redis error: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{
		"account_id": accountID,
		"balance":    value,
		"source":     "redis-cache",
	})
}

func enableCORS(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			return
		}
		next(w, r)
	}
}

func main() {
	connString := "postgres://apex:secret@localhost:5432/apexledger"

	pool, err := pgxpool.New(context.Background(), connString)
	if err != nil {
		fmt.Println("Unable to create connection pool:", err)
		os.Exit(1)
	}
	dbPool = pool
	defer dbPool.Close()

	err = dbPool.Ping(context.Background())
	if err != nil {
		fmt.Println("Could not connect to database:", err)
		os.Exit(1)
	}
	fmt.Println("Successfully connected to Postgres")

	kafkaWriter = &kafka.Writer{
		Addr:     kafka.TCP("localhost:9092"),
		Topic:    "transaction.ingest",
		Balancer: &kafka.LeastBytes{},
	}
	defer kafkaWriter.Close()
	fmt.Println("Kafka writer configured for topic: transaction.ingest")

	redisClient = redis.NewClient(&redis.Options{Addr: "localhost:6379"})
	pong, err := redisClient.Ping(context.Background()).Result()
	if err != nil {
		fmt.Println("Could not connect to Redis:", err)
		os.Exit(1)
	}
	fmt.Println("Gateway connected to Redis, ping response:", pong)

	// Background loop for broadcasting TPS metrics
	go func() {
		for range time.Tick(time.Second) {
			tps := txCounter.Swap(0)
			hub.Broadcast(MetricsEvent{
				Type:      "metrics",
				TPS:       tps,
				Timestamp: time.Now().UnixMilli(),
			})
		}
	}()

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "ApexLedger gateway is alive")
	})
	http.HandleFunc("/health/db", handleHealth)
	http.HandleFunc("/api/v1/transactions", enableCORS(handleTransaction))
	http.HandleFunc("/api/v1/accounts/", enableCORS(handleBalance))
	http.HandleFunc("/ws", handleWebSocket)

	fmt.Println("Server starting on http://localhost:8080")
	http.ListenAndServe(":8080", nil)
}