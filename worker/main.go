package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"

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

var dbPool *pgxpool.Pool
var redisClient *redis.Client

// syncBalanceToRedis recomputes one account's balance from Postgres
// (the source of truth) and writes it into Redis as a fast-read cache.
func syncBalanceToRedis(ctx context.Context, accountID string) error {
	var balance float64
	err := dbPool.QueryRow(ctx,
		`SELECT COALESCE(SUM(amount), 0) FROM ledger_entries WHERE account_id = $1`,
		accountID,
	).Scan(&balance)
	if err != nil {
		return fmt.Errorf("could not compute balance for %s: %w", accountID, err)
	}

	key := fmt.Sprintf("balance:%s", accountID)
	err = redisClient.Set(ctx, key, balance, 0).Err() // 0 = no expiry, always fresh
	if err != nil {
		return fmt.Errorf("could not write balance to redis for %s: %w", accountID, err)
	}

	fmt.Printf("Synced %s -> balance %.2f into Redis\n", key, balance)
	return nil
}

func processTransaction(req TransactionRequest) error {
	ctx := context.Background()

	tx, err := dbPool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("could not begin db transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	first, second := req.FromAccountID, req.ToAccountID
	if first > second {
		first, second = second, first
	}

	_, err = tx.Exec(ctx, `SELECT id FROM accounts WHERE id = $1 FOR UPDATE`, first)
	if err != nil {
		return fmt.Errorf("could not lock account %s: %w", first, err)
	}
	_, err = tx.Exec(ctx, `SELECT id FROM accounts WHERE id = $1 FOR UPDATE`, second)
	if err != nil {
		return fmt.Errorf("could not lock account %s: %w", second, err)
	}

	var existingCount int
	err = tx.QueryRow(ctx,
		`SELECT COUNT(*) FROM ledger_entries WHERE reference_id = $1`,
		req.ReferenceID,
	).Scan(&existingCount)
	if err != nil {
		return fmt.Errorf("could not check idempotency: %w", err)
	}
	if existingCount > 0 {
		fmt.Println("Duplicate reference_id detected, skipping:", req.ReferenceID)
		return tx.Commit(ctx)
	}

	_, err = tx.Exec(ctx,
		`INSERT INTO ledger_entries (account_id, amount, entry_type, reference_id)
		 VALUES ($1, $2, 'DEBIT', $3)`,
		req.FromAccountID, -req.Amount, req.ReferenceID,
	)
	if err != nil {
		return fmt.Errorf("could not insert debit entry: %w", err)
	}

	_, err = tx.Exec(ctx,
		`INSERT INTO ledger_entries (account_id, amount, entry_type, reference_id)
		 VALUES ($1, $2, 'CREDIT', $3)`,
		req.ToAccountID, req.Amount, req.ReferenceID,
	)
	if err != nil {
		return fmt.Errorf("could not insert credit entry: %w", err)
	}

	err = tx.Commit(ctx)
	if err != nil {
		return fmt.Errorf("could not commit transaction: %w", err)
	}

	// Only sync to Redis AFTER the Postgres commit succeeded -
	// Postgres remains the source of truth, Redis is just a fast mirror of it.
	if err := syncBalanceToRedis(ctx, req.FromAccountID); err != nil {
		fmt.Println("Warning: failed to sync sender balance to Redis:", err)
	}
	if err := syncBalanceToRedis(ctx, req.ToAccountID); err != nil {
		fmt.Println("Warning: failed to sync receiver balance to Redis:", err)
	}

	return nil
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
	fmt.Println("Worker connected to Postgres")

	redisClient = redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})
	pong, err := redisClient.Ping(context.Background()).Result()
	if err != nil {
		fmt.Println("Could not connect to Redis:", err)
		os.Exit(1)
	}
	fmt.Println("Worker connected to Redis, ping response:", pong)

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "transaction.ingest",
		GroupID: "ledger-workers",
	})
	defer reader.Close()

	fmt.Println("Worker listening on topic: transaction.ingest")

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			fmt.Println("Error reading message:", err)
			continue
		}

		var req TransactionRequest
		err = json.Unmarshal(msg.Value, &req)
		if err != nil {
			fmt.Println("Could not parse message, skipping:", err)
			continue
		}

		fmt.Printf("Processing transaction from Kafka: %+v\n", req)

		err = processTransaction(req)
		if err != nil {
			fmt.Println("Transaction failed:", err)
			continue
		}

		fmt.Println("Transaction committed successfully:", req.ReferenceID)
	}
}