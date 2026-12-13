package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Timing and retry settings.
const (
	leaseDuration = 5 * time.Second
	stepDuration  = 4 * time.Second
	reapEvery     = 3 * time.Second

	maxAttempts = 4
	baseBackoff = 2 * time.Second
	maxBackoff  = 30 * time.Second
)

var steps = []string{"step1", "step2", "step3"}

// Task represents one claimed unit of work.
type Task struct {
	ID      uuid.UUID
	RunID   uuid.UUID
	StepID  string
	Attempt int
}

func nextStep(current string) string {
	for i, s := range steps {
		if s == current && i+1 < len(steps) {
			return steps[i+1]
		}
	}
	return ""
}

// Exponential backoff with jitter.
func backoffDelay(attempt int) time.Duration {
	d := baseBackoff << (attempt - 1)

	if d > maxBackoff {
		d = maxBackoff
	}

	jitter := time.Duration(rand.Int63n(int64(d) / 4))
	return d + jitter
}

// Append an event to the run event log.
func appendEvent(
	ctx context.Context,
	tx pgx.Tx,
	runID uuid.UUID,
	eventType string,
	stepID string,
	payload any,
) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO events (run_id, seq, type, step_id, payload)
		SELECT
			$1::uuid,
			COALESCE(MAX(seq), 0) + 1,
			$2::text,
			NULLIF($3::text, ''),
			$4::jsonb
		FROM events
		WHERE run_id = $1::uuid
	`, runID, eventType, stepID, payload)

	return err
}

// Create a new run and its first task.
func createRun(
	ctx context.Context,
	pool *pgxpool.Pool,
) (uuid.UUID, error) {

	id := uuid.New()

	tx, err := pool.Begin(ctx)
	if err != nil {
		return uuid.Nil, err
	}
	defer tx.Rollback(ctx)

	_, err = tx.Exec(ctx,
		"INSERT INTO runs (id, status) VALUES ($1, $2)",
		id, "running",
	)
	if err != nil {
		return uuid.Nil, err
	}

	if err := appendEvent(
		ctx, tx, id, "RUN_STARTED", "", nil,
	); err != nil {
		return uuid.Nil, err
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO tasks
			(id, run_id, step_id, status, idempotency_key)
		VALUES ($1, $2, $3, $4, $5)
	`,
		uuid.New(),
		id,
		steps[0],
		"queued",
		fmt.Sprintf("%s:%s", id, steps[0]),
	)
	if err != nil {
		return uuid.Nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return uuid.Nil, err
	}

	return id, nil
}

// Atomically claim one queued task.
func claimTask(
	ctx context.Context,
	pool *pgxpool.Pool,
	workerID string,
) (*Task, error) {

	var t Task

	err := pool.QueryRow(ctx, `
		UPDATE tasks
		SET status = 'leased',
		    lease_owner = $1,
		    lease_expires_at = now() + make_interval(secs => $2)
		WHERE id = (
			SELECT id
			FROM tasks
			WHERE status = 'queued'
			  AND visible_at <= now()
			ORDER BY visible_at
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		)
		RETURNING id, run_id, step_id, attempt
	`,
		workerID,
		leaseDuration.Seconds(),
	).Scan(&t.ID, &t.RunID, &t.StepID, &t.Attempt)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}

	if err != nil {
		return nil, err
	}

	return &t, nil
}

// Reap expired leases.
func reapExpiredLeases(
	ctx context.Context,
	pool *pgxpool.Pool,
) (int64, error) {

	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	// Lock expired tasks.
	rows, err := tx.Query(ctx, `
		SELECT id, run_id, step_id, attempt
		FROM tasks
		WHERE status = 'leased'
		  AND lease_expires_at < now()
		FOR UPDATE SKIP LOCKED
	`)
	if err != nil {
		return 0, err
	}

	// Read all rows first.
	var expired []Task

	for rows.Next() {
		var t Task

		if err := rows.Scan(
			&t.ID,
			&t.RunID,
			&t.StepID,
			&t.Attempt,
		); err != nil {
			rows.Close()
			return 0, err
		}

		expired = append(expired, t)
	}

	rows.Close()

	if err := rows.Err(); err != nil {
		return 0, err
	}

	// Process expired tasks.
	for _, t := range expired {

		if t.Attempt >= maxAttempts {

			// 1. Mark task failed.
			_, err := tx.Exec(ctx, `
				UPDATE tasks
				SET status = 'failed',
				    lease_owner = NULL,
				    lease_expires_at = NULL
				WHERE id = $1
			`, t.ID)
			if err != nil {
				return 0, err
			}

			// 2. Append STEP_FAILED event.
			payload := map[string]any{
				"error":   "lease expired",
				"attempt": t.Attempt,
				"final":   true,
			}

			if err := appendEvent(
				ctx,
				tx,
				t.RunID,
				"STEP_FAILED",
				t.StepID,
				payload,
			); err != nil {
				return 0, err
			}

			// 3. Append RUN_FAILED event.
			if err := appendEvent(
				ctx,
				tx,
				t.RunID,
				"RUN_FAILED",
				"",
				nil,
			); err != nil {
				return 0, err
			}

			// 4. Mark run failed.
			_, err = tx.Exec(ctx, `
				UPDATE runs
				SET status = 'failed'
				WHERE id = $1
			`, t.RunID)
			if err != nil {
				return 0, err
			}

		} else {

			// Retry the task.
			_, err := tx.Exec(ctx, `
				UPDATE tasks
				SET status = 'queued',
				    lease_owner = NULL,
				    lease_expires_at = NULL,
				    attempt = attempt + 1
				WHERE id = $1
			`, t.ID)
			if err != nil {
				return 0, err
			}
		}
	}

	// Commit all changes.
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}

	return int64(len(expired)), nil
}

// Complete a task.
func completeTask(
	ctx context.Context,
	pool *pgxpool.Pool,
	t *Task,
	workerID string,
) error {

	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx, `
		UPDATE tasks
		SET status = 'done'
		WHERE id = $1
		  AND status = 'leased'
		  AND lease_owner = $2
	`, t.ID, workerID)

	if err != nil {
		return err
	}

	if tag.RowsAffected() == 0 {
		return errors.New("lost the lease: task is no longer owned by this worker")
	}

	if err := appendEvent(
		ctx, tx, t.RunID, "STEP_COMPLETED", t.StepID, nil,
	); err != nil {
		return err
	}

	if next := nextStep(t.StepID); next != "" {

		_, err = tx.Exec(ctx, `
			INSERT INTO tasks
				(id, run_id, step_id, status, idempotency_key)
			VALUES ($1, $2, $3, 'queued', $4)
		`,
			uuid.New(),
			t.RunID,
			next,
			fmt.Sprintf("%s:%s", t.RunID, next),
		)

		if err != nil {
			return err
		}

	} else {

		if err := appendEvent(
			ctx, tx, t.RunID, "RUN_COMPLETED", "", nil,
		); err != nil {
			return err
		}

		_, err = tx.Exec(ctx, `
			UPDATE runs SET status = 'completed' WHERE id = $1
		`, t.RunID)

		if err != nil {
			return err
		}
	}

	return tx.Commit(ctx)
}

// Handle failed attempts.
func failTask(
	ctx context.Context,
	pool *pgxpool.Pool,
	t *Task,
	workerID string,
	stepErr error,
) (retrying bool, delay time.Duration, err error) {

	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, 0, err
	}
	defer tx.Rollback(ctx)

	final := t.Attempt >= maxAttempts

	var tag interface {
		RowsAffected() int64
	}

	if final {

		tag, err = tx.Exec(ctx, `
			UPDATE tasks
			SET status = 'failed',
			    lease_owner = NULL,
			    lease_expires_at = NULL
			WHERE id = $1
			  AND status = 'leased'
			  AND lease_owner = $2
		`, t.ID, workerID)

	} else {

		delay = backoffDelay(t.Attempt)

		tag, err = tx.Exec(ctx, `
			UPDATE tasks
			SET status = 'queued',
			    lease_owner = NULL,
			    lease_expires_at = NULL,
			    attempt = attempt + 1,
			    visible_at = now() + make_interval(secs => $3)
			WHERE id = $1
			  AND status = 'leased'
			  AND lease_owner = $2
		`,
			t.ID,
			workerID,
			delay.Seconds(),
		)
	}

	if err != nil {
		return false, 0, err
	}

	if tag.RowsAffected() == 0 {
		return false, 0, errors.New("lost the lease: task is no longer owned by this worker")
	}

	payload := map[string]any{
		"error":   stepErr.Error(),
		"attempt": t.Attempt,
		"final":   final,
	}

	if err := appendEvent(
		ctx, tx, t.RunID, "STEP_FAILED", t.StepID, payload,
	); err != nil {
		return false, 0, err
	}

	if final {

		if err := appendEvent(
			ctx, tx, t.RunID, "RUN_FAILED", "", nil,
		); err != nil {
			return false, 0, err
		}

		_, err = tx.Exec(ctx, `
			UPDATE runs SET status = 'failed' WHERE id = $1
		`, t.RunID)

		if err != nil {
			return false, 0, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return false, 0, err
	}

	return !final, delay, nil
}

// Simulated step execution.
func doStep(ctx context.Context, t *Task) error {

	if os.Getenv("CRASH_STEP") == t.StepID {
		fmt.Println("simulating a crash during", t.StepID)
		os.Exit(1)
	}

	select {
	case <-time.After(stepDuration):
	case <-ctx.Done():
		return ctx.Err()
	}

	if failStep := os.Getenv("FAIL_STEP"); failStep != "" &&
		failStep == t.StepID {

		failUntil := 1000

		if v := os.Getenv("FAIL_UNTIL"); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				failUntil = n
			}
		}

		if t.Attempt < failUntil {
			return fmt.Errorf(
				"simulated failure of %s (attempt %d)",
				t.StepID,
				t.Attempt,
			)
		}
	}

	return nil
}

// Renew task lease periodically.
func startHeartbeat(
	ctx context.Context,
	pool *pgxpool.Pool,
	taskID uuid.UUID,
	workerID string,
	onLost func(),
) (stop func()) {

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
					WHERE id = $1
					  AND status = 'leased'
					  AND lease_owner = $2
				`,
					taskID,
					workerID,
					leaseDuration.Seconds(),
				)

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

	return func() {
		close(done)
	}
}

// Main worker loop.
func runWorker(
	ctx context.Context,
	pool *pgxpool.Pool,
	workerID string,
	heartbeatOn bool,
) {

	fmt.Println(workerID, "started; heartbeat on:", heartbeatOn)

	lastReap := time.Now()

	for {

		// Periodically reap expired leases.
		if time.Since(lastReap) > reapEvery {

			n, err := reapExpiredLeases(ctx, pool)

			if err != nil {
				log.Println("reap error:", err)
			} else if n > 0 {
				fmt.Println(workerID, "re-queued", n, "expired tasks")
			}

			lastReap = time.Now()
		}

		// Claim a task.
		t, err := claimTask(ctx, pool, workerID)

		if err != nil {
			log.Println("claim error:", err)
			time.Sleep(time.Second)
			continue
		}

		if t == nil {
			time.Sleep(time.Second)
			continue
		}

		fmt.Println(
			workerID,
			"working on",
			t.StepID,
			"of run",
			t.RunID,
			"(attempt",
			t.Attempt,
			")",
		)

		// Prepare work context.
		workCtx, cancelWork := context.WithCancel(ctx)

		stopHeartbeat := func() {}

		if heartbeatOn {
			stopHeartbeat = startHeartbeat(
				workCtx,
				pool,
				t.ID,
				workerID,
				cancelWork,
			)
		}

		// Execute task.
		stepErr := doStep(workCtx, t)

		stopHeartbeat()

		lost := workCtx.Err() != nil

		cancelWork()

		if lost {
			fmt.Println(
				workerID,
				"lost the lease on",
				t.StepID,
				"- abandoning it",
			)
			continue
		}

		// Handle task failure.
		if stepErr != nil {

			retrying, delay, ferr := failTask(
				ctx,
				pool,
				t,
				workerID,
				stepErr,
			)

			if ferr != nil {
				log.Println(workerID, "fail error:", ferr)
				continue
			}

			if retrying {
				fmt.Println(
					workerID,
					t.StepID,
					"failed:",
					stepErr,
					"- retry in",
					delay.Round(100*time.Millisecond),
				)
			} else {
				fmt.Println(
					workerID,
					t.StepID,
					"failed for good after",
					t.Attempt,
					"attempts - run marked failed",
				)
			}

			continue
		}

		// Complete successful task.
		if err := completeTask(
			ctx, pool, t, workerID,
		); err != nil {
			log.Println(workerID, "complete error:", err)
			continue
		}

		fmt.Println(
			workerID,
			"completed",
			t.StepID,
			"of run",
			t.RunID,
		)
	}
}

// Application entry point.
func main() {

	dsn := os.Getenv("DATABASE_URL")

	if dsn == "" {
		dsn = "postgres://app:app@localhost:5432/agents"
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		30*time.Second,
	)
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
		fmt.Println(
			"usage: go run ./cmd/worker create | claim <name> | reap | work <name>",
		)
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

		t, err := claimTask(ctx, pool, workerID)
		if err != nil {
			log.Fatal(err)
		}

		if t == nil {
			fmt.Println(workerID, "found no task to claim")
			return
		}

		fmt.Println(
			workerID,
			"claimed task",
			t.ID,
			"run",
			t.RunID,
			"step",
			t.StepID,
		)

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

		runWorker(
			context.Background(),
			pool,
			workerID,
			heartbeatOn,
		)

	default:

		fmt.Println("unknown command:", os.Args[1])
	}
}
