package main

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// chaosWorker is one worker running as a separate OS process.
type chaosWorker struct {
	name   string
	cmd    *exec.Cmd
	killed bool
}

func startChaosWorker(exe, name string) (*chaosWorker, error) {
	cmd := exec.Command(exe, "work", name)
	// worker output is discarded; the chaos runner prints its own progress
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return &chaosWorker{name: name, cmd: cmd}, nil
}

// kill sends SIGKILL: nothing is cleaned up, exactly like a real crash.
func (w *chaosWorker) kill() {
	if w.killed {
		return
	}
	w.killed = true
	_ = w.cmd.Process.Kill()
	go w.cmd.Wait() // reap the process so it does not linger
}

func runCounts(ctx context.Context, pool *pgxpool.Pool) (map[string]int, error) {
	rows, err := pool.Query(ctx, `SELECT status, count(*) FROM runs GROUP BY status`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	counts := map[string]int{}
	for rows.Next() {
		var status string
		var n int
		if err := rows.Scan(&status, &n); err != nil {
			return nil, err
		}
		counts[status] = n
	}
	return counts, rows.Err()
}

// runChaos creates runs, starts workers, kills random workers while the runs
// execute, waits for the system to settle, then checks the invariants.
// It reports whether everything passed.
func runChaos(pool *pgxpool.Pool, numRuns, numWorkers int, killEvery, timeout time.Duration) (bool, error) {
	ctx := context.Background()

	exe, err := os.Executable()
	if err != nil {
		return false, err
	}

	for i := 0; i < numRuns; i++ {
		if _, err := createRun(ctx, pool); err != nil {
			return false, err
		}
	}
	fmt.Println("created", numRuns, "runs; starting", numWorkers, "workers")

	workers := make([]*chaosWorker, 0, numWorkers)
	nextName := 1
	for i := 0; i < numWorkers; i++ {
		w, err := startChaosWorker(exe, fmt.Sprintf("chaos-%d", nextName))
		if err != nil {
			return false, err
		}
		nextName++
		workers = append(workers, w)
	}
	// never leave worker processes behind, even on an early return
	defer func() {
		for _, w := range workers {
			w.kill()
		}
	}()

	kills := 0
	start := time.Now()
	nextKill := start.Add(killEvery)
	nextReport := start.Add(5 * time.Second)
	settled := false

	for time.Since(start) < timeout {
		time.Sleep(500 * time.Millisecond)

		if time.Now().After(nextKill) {
			i := rand.Intn(len(workers))
			victim := workers[i]
			victim.kill()
			kills++
			fmt.Println("killed", victim.name)

			w, err := startChaosWorker(exe, fmt.Sprintf("chaos-%d", nextName))
			if err != nil {
				return false, err
			}
			nextName++
			workers[i] = w

			// next kill after a random time between killEvery/2 and 1.5 * killEvery
			nextKill = time.Now().Add(killEvery/2 + time.Duration(rand.Int63n(int64(killEvery))))
		}

		if time.Now().After(nextReport) {
			counts, err := runCounts(ctx, pool)
			if err != nil {
				return false, err
			}
			fmt.Printf("[%3.0fs] running=%d completed=%d failed=%d kills=%d\n",
				time.Since(start).Seconds(), counts["running"], counts["completed"], counts["failed"], kills)
			if counts["running"] == 0 {
				settled = true
				break
			}
			nextReport = time.Now().Add(5 * time.Second)
		}
	}
	if !settled {
		fmt.Println("timeout reached: some runs did not finish")
	}

	// stop every worker before checking, so nothing changes under the checks
	for _, w := range workers {
		w.kill()
	}
	time.Sleep(time.Second) // let the database drop connections from killed processes

	// summary numbers
	var leaseExpired int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE type = 'LEASE_EXPIRED'`).Scan(&leaseExpired); err != nil {
		return false, err
	}
	counts, err := runCounts(ctx, pool)
	if err != nil {
		return false, err
	}
	fmt.Printf("\nsummary: completed=%d failed=%d running=%d | workers killed=%d | LEASE_EXPIRED events=%d\n",
		counts["completed"], counts["failed"], counts["running"], kills, leaseExpired)

	// invariants
	sqlBytes, err := os.ReadFile("scripts/invariants.sql")
	if err != nil {
		return false, fmt.Errorf("cannot read scripts/invariants.sql (run from the project root): %w", err)
	}
	rows, err := pool.Query(ctx, string(sqlBytes))
	if err != nil {
		return false, err
	}
	defer rows.Close()

	violations := 0
	for rows.Next() {
		var violation, detail string
		if err := rows.Scan(&violation, &detail); err != nil {
			return false, err
		}
		fmt.Println("VIOLATION:", violation, "-", detail)
		violations++
	}
	if err := rows.Err(); err != nil {
		return false, err
	}

	if violations == 0 && settled {
		fmt.Println("PASS: every run finished and all invariants hold")
		return true, nil
	}
	fmt.Println("FAIL:", violations, "invariant violations; settled =", settled)
	return false, nil
}
