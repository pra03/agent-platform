package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// createRun inserts a run, its first event and its first task
// in ONE transaction: all three are saved, or none are.
func createRun(ctx context.Context, pool *pgxpool.Pool) (uuid.UUID, error) {
	id := uuid.New()

	tx, err := pool.Begin(ctx)
	if err != nil {
		return uuid.Nil, err
	}
	defer tx.Rollback(ctx)

	_, err = tx.Exec(ctx,
		"INSERT INTO runs (id, status) VALUES ($1, $2)", id, "running")
	if err != nil {
		return uuid.Nil, err
	}

	_, err = tx.Exec(ctx,
		"INSERT INTO events (run_id, seq, type) VALUES ($1, $2, $3)",
		id, 1, "RUN_STARTED")
	if err != nil {
		return uuid.Nil, err
	}

	_, err = tx.Exec(ctx,
		`INSERT INTO tasks (id, run_id, step_id, status, idempotency_key)
		 VALUES ($1, $2, $3, $4, $5)`,
		uuid.New(), id, "step1", "queued", fmt.Sprintf("%s:%s", id, "step1"))
	if err != nil {
		return uuid.Nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return uuid.Nil, err
	}
	return id, nil
}

// claimTask atomically takes one queued task for this worker.
// found is false when there was nothing to claim.
func claimTask(ctx context.Context, pool *pgxpool.Pool, workerID string) (taskID, runID uuid.UUID, stepID string, found bool, err error) {
	err = pool.QueryRow(ctx, `
		UPDATE tasks SET status = 'leased', lease_owner = $1,
		       lease_expires_at = now() + interval '30 seconds'
		WHERE id = (
		  SELECT id FROM tasks
		  WHERE status = 'queued' AND visible_at <= now()
		  ORDER BY visible_at
		  FOR UPDATE SKIP LOCKED
		  LIMIT 1
		)
		RETURNING id, run_id, step_id`, workerID).Scan(&taskID, &runID, &stepID)

	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, uuid.Nil, "", false, nil // nothing to claim is not an error
	}
	if err != nil {
		return uuid.Nil, uuid.Nil, "", false, err
	}
	return taskID, runID, stepID, true, nil
}
func reapExpiredLeases(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
	tag, err := pool.Exec(ctx, `
		UPDATE tasks
		SET status = 'queued',
		    lease_owner = NULL,
		    lease_expires_at = NULL,
		    attempt = attempt + 1
		WHERE status = 'leased' AND lease_expires_at < now()`)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func main() {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://app:app@localhost:5432/agents"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		log.Fatal(err)
	}

	if len(os.Args) < 2 {
		fmt.Println("usage: go run ./cmd/worker create | claim <worker-name>")
		return
	}

	switch os.Args[1] {
	case "create":
		id, err := createRun(ctx, pool)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("created run with first task:", id)

	case "claim":
		workerID := "worker-?"
		if len(os.Args) > 2 {
			workerID = os.Args[2]
		}
		taskID, runID, stepID, found, err := claimTask(ctx, pool, workerID)
		if err != nil {
			log.Fatal(err)
		}
		if !found {
			fmt.Println(workerID, "found no task to claim")
			return
		}
		fmt.Println(workerID, "claimed task", taskID, "run", runID, "step", stepID)
		time.Sleep(10 * time.Second) // pretend to work, so you can run a second worker meanwhile
	case "reap":
		n, err := reapExpiredLeases(ctx, pool)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("re-queued", n, "tasks with expired leases")
	default:
		fmt.Println("unknown command:", os.Args[1])
	}
}
