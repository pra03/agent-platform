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

// Timing and retry settings (small values so experiments finish quickly).
const (
	leaseDuration = 5 * time.Second // how long a claim lasts without a heartbeat
	stepDuration  = 4 * time.Second // how long the pretend work takes
	reapEvery     = 3 * time.Second // how often a worker checks for expired leases

	maxAttempts = 4                // after this many failed attempts the run fails
	baseBackoff = 2 * time.Second  // delay before the 2nd attempt
	maxBackoff  = 30 * time.Second // the delay never grows past this
)

var steps = []string{"step1", "step2", "step3"}

// Task is one claimed unit of work.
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

// backoffDelay doubles with each attempt (2s, 4s, 8s ...), capped, plus up to 25% jitter.
func backoffDelay(attempt int) time.Duration {
	d := baseBackoff << (attempt - 1)
	if d > maxBackoff {
		d = maxBackoff
	}
	jitter := time.Duration(rand.Int63n(int64(d) / 4))
	return d + jitter
}

// appendEvent adds the next numbered event to a run's log, inside the caller's transaction.
func appendEvent(ctx context.Context, tx pgx.Tx, runID uuid.UUID, eventType, stepID string, payload any) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO events (run_id, seq, type, step_id, payload)
		SELECT $1::uuid, COALESCE(MAX(seq), 0) + 1, $2::text, NULLIF($3::text, ''), $4::jsonb
		FROM events WHERE run_id = $1::uuid`,
		runID, eventType, stepID, payload)
	return err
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

	if err := appendEvent(ctx, tx, id, "RUN_STARTED", "", nil); err != nil {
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

// claimTask atomically takes one queued task and leases it. It returns nil when there is nothing to claim.
func claimTask(ctx context.Context, pool *pgxpool.Pool, workerID string) (*Task, error) {
	var t Task
	err := pool.QueryRow(ctx, `
		UPDATE tasks SET status = 'leased', lease_owner = $1,
		       lease_expires_at = now() + make_interval(secs => $2)
		WHERE id = (
		  SELECT id FROM tasks
		  WHERE status = 'queued' AND visible_at <= now()
		  ORDER BY visible_at
		  FOR UPDATE SKIP LOCKED
		  LIMIT 1
		)
		RETURNING id, run_id, step_id, attempt`,
		workerID, leaseDuration.Seconds()).Scan(&t.ID, &t.RunID, &t.StepID, &t.Attempt)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil // nothing to claim is not an error
	}
	if err != nil {
		return nil, err
	}
	return &t, nil
}

// reapExpiredLeases handles tasks whose lease expired (the worker crashed or stalled).
// Below maxAttempts the task goes back in the queue and a LEASE_EXPIRED event is logged.
// At maxAttempts the task, the step and the run are failed.
// Everything happens in ONE transaction.
func reapExpiredLeases(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	// lock the expired tasks so two reapers cannot handle the same one
	rows, err := tx.Query(ctx, `
		SELECT id, run_id, step_id, attempt FROM tasks
		WHERE status = 'leased' AND lease_expires_at < now()
		FOR UPDATE SKIP LOCKED`)
	if err != nil {
		return 0, err
	}

	// read ALL rows first, then close, because one transaction
	// can only have one open result set at a time
	var expired []Task
	for rows.Next() {
		var t Task
		if err := rows.Scan(&t.ID, &t.RunID, &t.StepID, &t.Attempt); err != nil {
			rows.Close()
			return 0, err
		}
		expired = append(expired, t)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}

	for _, t := range expired {
		if t.Attempt >= maxAttempts {
			// out of attempts: fail the task, the step and the run
			_, err := tx.Exec(ctx, `
				UPDATE tasks
				SET status = 'failed', lease_owner = NULL, lease_expires_at = NULL
				WHERE id = $1`, t.ID)
			if err != nil {
				return 0, err
			}

			payload := map[string]any{
				"error":   "lease expired",
				"cause":   "worker stopped renewing its lease",
				"attempt": t.Attempt,
				"final":   true,
			}
			if err := appendEvent(ctx, tx, t.RunID, "STEP_FAILED", t.StepID, payload); err != nil {
				return 0, err
			}
			if err := appendEvent(ctx, tx, t.RunID, "RUN_FAILED", "", nil); err != nil {
				return 0, err
			}
			_, err = tx.Exec(ctx, `UPDATE runs SET status = 'failed' WHERE id = $1`, t.RunID)
			if err != nil {
				return 0, err
			}
		} else {
			// attempts left: back in the queue, and leave a trace in the log
			_, err := tx.Exec(ctx, `
				UPDATE tasks
				SET status = 'queued', lease_owner = NULL, lease_expires_at = NULL,
				    attempt = attempt + 1
				WHERE id = $1`, t.ID)
			if err != nil {
				return 0, err
			}

			payload := map[string]any{
				"cause":      "worker stopped renewing its lease",
				"attempt":    t.Attempt,
				"will_retry": true,
			}
			if err := appendEvent(ctx, tx, t.RunID, "LEASE_EXPIRED", t.StepID, payload); err != nil {
				return 0, err
			}
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return int64(len(expired)), nil
}

// completeTask finishes a step in ONE transaction (fenced by lease ownership).
func completeTask(ctx context.Context, pool *pgxpool.Pool, t *Task, workerID string) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx,
		`UPDATE tasks SET status = 'done'
		 WHERE id = $1 AND status = 'leased' AND lease_owner = $2`,
		t.ID, workerID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return errors.New("lost the lease: task is no longer owned by this worker")
	}

	if err := appendEvent(ctx, tx, t.RunID, "STEP_COMPLETED", t.StepID, nil); err != nil {
		return err
	}

	if next := nextStep(t.StepID); next != "" {
		_, err = tx.Exec(ctx,
			`INSERT INTO tasks (id, run_id, step_id, status, idempotency_key)
			 VALUES ($1, $2, $3, 'queued', $4)`,
			uuid.New(), t.RunID, next, fmt.Sprintf("%s:%s", t.RunID, next))
		if err != nil {
			return err
		}
	} else {
		if err := appendEvent(ctx, tx, t.RunID, "RUN_COMPLETED", "", nil); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE runs SET status = 'completed' WHERE id = $1`, t.RunID)
		if err != nil {
			return err
		}
	}

	return tx.Commit(ctx)
}

// failTask records a failed attempt in ONE transaction (fenced by lease ownership).
// Below maxAttempts the task is re-queued after a backoff delay; on the last
// attempt the task and the run are marked failed.
func failTask(ctx context.Context, pool *pgxpool.Pool, t *Task, workerID string, stepErr error) (retrying bool, delay time.Duration, err error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, 0, err
	}
	defer tx.Rollback(ctx)

	final := t.Attempt >= maxAttempts

	var tag interface{ RowsAffected() int64 }
	if final {
		tag, err = tx.Exec(ctx, `
			UPDATE tasks SET status = 'failed', lease_owner = NULL, lease_expires_at = NULL
			WHERE id = $1 AND status = 'leased' AND lease_owner = $2`,
			t.ID, workerID)
	} else {
		delay = backoffDelay(t.Attempt)
		tag, err = tx.Exec(ctx, `
			UPDATE tasks SET status = 'queued', lease_owner = NULL, lease_expires_at = NULL,
			       attempt = attempt + 1,
			       visible_at = now() + make_interval(secs => $3)
			WHERE id = $1 AND status = 'leased' AND lease_owner = $2`,
			t.ID, workerID, delay.Seconds())
	}
	if err != nil {
		return false, 0, err
	}
	if tag.RowsAffected() == 0 {
		return false, 0, errors.New("lost the lease: task is no longer owned by this worker")
	}

	payload := map[string]any{
		"error":   stepErr.Error(),
		"cause":   "step returned an error",
		"attempt": t.Attempt,
		"final":   final,
	}
	if err := appendEvent(ctx, tx, t.RunID, "STEP_FAILED", t.StepID, payload); err != nil {
		return false, 0, err
	}

	if final {
		if err := appendEvent(ctx, tx, t.RunID, "RUN_FAILED", "", nil); err != nil {
			return false, 0, err
		}
		_, err = tx.Exec(ctx, `UPDATE runs SET status = 'failed' WHERE id = $1`, t.RunID)
		if err != nil {
			return false, 0, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return false, 0, err
	}
	return !final, delay, nil
}

// doStep is the pretend work. It can be made to misbehave on purpose:
//
//	CRASH_STEP=step2               the process dies during step2 (like a real crash)
//	FAIL_STEP=step2                step2 always returns an error
//	FAIL_STEP=step2 FAIL_UNTIL=3   step2 fails on attempts 1 and 2, succeeds on attempt 3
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

	if failStep := os.Getenv("FAIL_STEP"); failStep != "" && failStep == t.StepID {
		failUntil := 1000
		if v := os.Getenv("FAIL_UNTIL"); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				failUntil = n
			}
		}
		if t.Attempt < failUntil {
			return fmt.Errorf("simulated failure of %s (attempt %d)", t.StepID, t.Attempt)
		}
	}
	return nil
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
	// REAPER=off switches the reaper off, to prove the chaos test can fail
	reaperOn := os.Getenv("REAPER") != "off"
	fmt.Println(workerID, "started; heartbeat on:", heartbeatOn, "reaper on:", reaperOn)
	lastReap := time.Now()
	for {
		if reaperOn && time.Since(lastReap) > reapEvery {
			n, err := reapExpiredLeases(ctx, pool)
			if err != nil {
				log.Println("reap error:", err)
			} else if n > 0 {
				fmt.Println(workerID, "handled", n, "expired tasks")
			}
			lastReap = time.Now()
		}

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

		fmt.Println(workerID, "working on", t.StepID, "of run", t.RunID, "(attempt", t.Attempt, ")")

		workCtx, cancelWork := context.WithCancel(ctx)
		stopHeartbeat := func() {}
		if heartbeatOn {
			stopHeartbeat = startHeartbeat(workCtx, pool, t.ID, workerID, cancelWork)
		}

		stepErr := doStep(workCtx, t)
		stopHeartbeat()
		lost := workCtx.Err() != nil // only the heartbeat cancels workCtx before we do
		cancelWork()

		if lost {
			fmt.Println(workerID, "lost the lease on", t.StepID, "- abandoning it")
			continue
		}

		if stepErr != nil {
			retrying, delay, ferr := failTask(ctx, pool, t, workerID, stepErr)
			if ferr != nil {
				log.Println(workerID, "fail error:", ferr)
				continue
			}
			if retrying {
				fmt.Println(workerID, t.StepID, "failed:", stepErr, "- retry in", delay.Round(100*time.Millisecond))
			} else {
				fmt.Println(workerID, t.StepID, "failed for good after", t.Attempt, "attempts - run marked failed")
			}
			continue
		}

		if err := completeTask(ctx, pool, t, workerID); err != nil {
			log.Println(workerID, "complete error:", err)
			continue
		}
		fmt.Println(workerID, "completed", t.StepID, "of run", t.RunID)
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
		fmt.Println("usage: go run ./cmd/worker create | claim <name> | reap | work <name> | chaos [runs] [workers] [timeoutSeconds]")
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
		fmt.Println(workerID, "claimed task", t.ID, "run", t.RunID, "step", t.StepID)
		time.Sleep(10 * time.Second)

	case "reap":
		n, err := reapExpiredLeases(ctx, pool)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("handled", n, "tasks with expired leases")

	case "work":
		workerID := "worker-?"
		if len(os.Args) > 2 {
			workerID = os.Args[2]
		}
		heartbeatOn := os.Getenv("HEARTBEAT") != "off"
		runWorker(context.Background(), pool, workerID, heartbeatOn)

	case "chaos":
		numRuns, numWorkers, timeoutSecs := 10, 3, 240
		if len(os.Args) > 2 {
			if n, err := strconv.Atoi(os.Args[2]); err == nil {
				numRuns = n
			}
		}
		if len(os.Args) > 3 {
			if n, err := strconv.Atoi(os.Args[3]); err == nil {
				numWorkers = n
			}
		}
		if len(os.Args) > 4 {
			if n, err := strconv.Atoi(os.Args[4]); err == nil {
				timeoutSecs = n
			}
		}
		ok, err := runChaos(pool, numRuns, numWorkers, 6*time.Second, time.Duration(timeoutSecs)*time.Second)
		if err != nil {
			log.Fatal(err)
		}
		if !ok {
			os.Exit(1)
		}

	case "serve":
		addr := "127.0.0.1:8080"
		if len(os.Args) > 2 {
			addr = os.Args[2]
		}
		log.Fatal(serveView(pool, addr))

	default:
		fmt.Println("unknown command:", os.Args[1])
	}
}
