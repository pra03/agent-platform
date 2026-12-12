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

// Timing for the experiment. A step (12s) is deliberately longer than the lease (5s).
const (
	leaseDuration = 5 * time.Second  // how long a claim lasts without renewal
	stepDuration  = 12 * time.Second // how long the pretend work takes
	reapEvery     = 3 * time.Second  // how often a worker checks for expired leases
)

var steps = []string{"step1", "step2", "step3"}

func nextStep(current string) string {
	for i, s := range steps {
		if s == current && i+1 < len(steps) {
			return steps[i+1]
		}
	}
	return ""
}

// createRun saves a run, its first event and its first task in ONE transaction.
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
		uuid.New(), id, steps[0], "queued", fmt.Sprintf("%s:%s", id, steps[0]))
	if err != nil {
		return uuid.Nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return uuid.Nil, err
	}
	return id, nil
}

// claimTask atomically takes one queued task and leases it for leaseDuration.
func claimTask(ctx context.Context, pool *pgxpool.Pool, workerID string) (taskID, runID uuid.UUID, stepID string, found bool, err error) {
	err = pool.QueryRow(ctx, `
		UPDATE tasks SET status = 'leased', lease_owner = $1,
		       lease_expires_at = now() + make_interval(secs => $2)
		WHERE id = (
		  SELECT id FROM tasks
		  WHERE status = 'queued' AND visible_at <= now()
		  ORDER BY visible_at
		  FOR UPDATE SKIP LOCKED
		  LIMIT 1
		)
		RETURNING id, run_id, step_id`, workerID, leaseDuration.Seconds()).Scan(&taskID, &runID, &stepID)

	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, uuid.Nil, "", false, nil
	}
	if err != nil {
		return uuid.Nil, uuid.Nil, "", false, err
	}
	return taskID, runID, stepID, true, nil
}

// reapExpiredLeases returns tasks with expired leases to the queue.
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

// completeTask finishes a step in ONE transaction (fenced by lease ownership).
func completeTask(ctx context.Context, pool *pgxpool.Pool, taskID, runID uuid.UUID, stepID, workerID string) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx,
		`UPDATE tasks SET status = 'done'
		 WHERE id = $1 AND status = 'leased' AND lease_owner = $2`,
		taskID, workerID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return errors.New("lost the lease: task is no longer owned by this worker")
	}

	var seq int64
	err = tx.QueryRow(ctx,
		`SELECT COALESCE(MAX(seq), 0) + 1 FROM events WHERE run_id = $1`, runID).Scan(&seq)
	if err != nil {
		return err
	}

	_, err = tx.Exec(ctx,
		`INSERT INTO events (run_id, seq, type, step_id) VALUES ($1, $2, $3, $4)`,
		runID, seq, "STEP_COMPLETED", stepID)
	if err != nil {
		return err
	}

	if next := nextStep(stepID); next != "" {
		_, err = tx.Exec(ctx,
			`INSERT INTO tasks (id, run_id, step_id, status, idempotency_key)
			 VALUES ($1, $2, $3, 'queued', $4)`,
			uuid.New(), runID, next, fmt.Sprintf("%s:%s", runID, next))
		if err != nil {
			return err
		}
	} else {
		_, err = tx.Exec(ctx,
			`INSERT INTO events (run_id, seq, type) VALUES ($1, $2, 'RUN_COMPLETED')`,
			runID, seq+1)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE runs SET status = 'completed' WHERE id = $1`, runID)
		if err != nil {
			return err
		}
	}

	return tx.Commit(ctx)
}

// startHeartbeat renews the lease every leaseDuration/3 while work is running.
// If the renewal affects 0 rows, this worker no longer owns the task, so it
// calls onLost. The returned function stops the heartbeat.
func startHeartbeat(ctx context.Context, pool *pgxpool.Pool, taskID uuid.UUID, workerID string, onLost func()) (stop func()) {
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(leaseDuration / 3)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				tag, err := pool.Exec(ctx, `
					UPDATE tasks
					SET lease_expires_at = now() + make_interval(secs => $3)
					WHERE id = $1 AND status = 'leased' AND lease_owner = $2`,
					taskID, workerID, leaseDuration.Seconds())
				if err != nil {
					log.Println(workerID, "heartbeat error:", err)
					continue
				}
				if tag.RowsAffected() == 0 {
					onLost()
					return
				}
			}
		}
	}()
	return func() { close(done) }
}

func runWorker(ctx context.Context, pool *pgxpool.Pool, workerID string, heartbeatOn bool) {
	fmt.Println(workerID, "started; heartbeat on:", heartbeatOn)
	lastReap := time.Now()
	for {
		if time.Since(lastReap) > reapEvery {
			n, err := reapExpiredLeases(ctx, pool)
			if err != nil {
				log.Println("reap error:", err)
			} else if n > 0 {
				fmt.Println(workerID, "re-queued", n, "expired tasks")
			}
			lastReap = time.Now()
		}

		taskID, runID, stepID, found, err := claimTask(ctx, pool, workerID)
		if err != nil {
			log.Println("claim error:", err)
			time.Sleep(time.Second)
			continue
		}
		if !found {
			time.Sleep(time.Second)
			continue
		}

		fmt.Println(workerID, "working on", stepID, "of run", runID)

		workCtx, cancelWork := context.WithCancel(ctx)
		stopHeartbeat := func() {}
		if heartbeatOn {
			stopHeartbeat = startHeartbeat(workCtx, pool, taskID, workerID, cancelWork)
		}

		lostLease := false
		select {
		case <-time.After(stepDuration): // the pretend work finished
		case <-workCtx.Done(): // the heartbeat says we lost the task
			lostLease = true
		}
		stopHeartbeat()
		cancelWork()

		if lostLease {
			fmt.Println(workerID, "lost the lease on", stepID, "- abandoning it")
			continue
		}

		if err := completeTask(ctx, pool, taskID, runID, stepID, workerID); err != nil {
			log.Println(workerID, "complete error:", err)
			continue
		}
		fmt.Println(workerID, "completed", stepID, "of run", runID)
	}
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
		fmt.Println("usage: go run ./cmd/worker create | claim <name> | reap | work <name>")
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
		time.Sleep(10 * time.Second)

	case "reap":
		n, err := reapExpiredLeases(ctx, pool)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("re-queued", n, "tasks with expired leases")

	case "work":
		workerID := "worker-?"
		if len(os.Args) > 2 {
			workerID = os.Args[2]
		}
		heartbeatOn := os.Getenv("HEARTBEAT") != "off"
		runWorker(context.Background(), pool, workerID, heartbeatOn)

	default:
		fmt.Println("unknown command:", os.Args[1])
	}
}
