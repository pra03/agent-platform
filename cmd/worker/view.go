package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
)

type runRow struct {
	ID        string  `json:"id"`
	Status    string  `json:"status"`
	Events    int     `json:"events"`
	LastEvent string  `json:"last_event"`
	Age       float64 `json:"age_seconds"`
}

type taskRow struct {
	RunID      string  `json:"run_id"`
	Step       string  `json:"step"`
	Status     string  `json:"status"`
	Attempt    int     `json:"attempt"`
	LeaseOwner string  `json:"lease_owner"`
	LeaseLeft  float64 `json:"lease_left_seconds"`
	VisibleIn  float64 `json:"visible_in_seconds"`
}

type eventRow struct {
	RunID   string  `json:"run_id"`
	Seq     int     `json:"seq"`
	Type    string  `json:"type"`
	Step    string  `json:"step"`
	Payload string  `json:"payload"`
	Age     float64 `json:"age_seconds"`
}

type viewState struct {
	RunCounts  map[string]int `json:"run_counts"`
	TaskCounts map[string]int `json:"task_counts"`
	Runs       []runRow       `json:"runs"`
	Tasks      []taskRow      `json:"tasks"`
	Events     []eventRow     `json:"events"`
}

func countBy(ctx context.Context, pool *pgxpool.Pool, query string) (map[string]int, error) {
	rows, err := pool.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	m := map[string]int{}
	for rows.Next() {
		var k string
		var n int
		if err := rows.Scan(&k, &n); err != nil {
			return nil, err
		}
		m[k] = n
	}
	return m, rows.Err()
}

func loadViewState(ctx context.Context, pool *pgxpool.Pool) (*viewState, error) {
	st := &viewState{Runs: []runRow{}, Tasks: []taskRow{}, Events: []eventRow{}}
	var err error

	if st.RunCounts, err = countBy(ctx, pool, `SELECT status, count(*) FROM runs GROUP BY status`); err != nil {
		return nil, err
	}
	if st.TaskCounts, err = countBy(ctx, pool, `SELECT status, count(*) FROM tasks GROUP BY status`); err != nil {
		return nil, err
	}

	// latest runs (ordered by their first event, so no extra column is needed)
	rr, err := pool.Query(ctx, `
		SELECT r.id::text, r.status,
		       (SELECT count(*) FROM events e WHERE e.run_id = r.id),
		       COALESCE((SELECT e.type FROM events e WHERE e.run_id = r.id ORDER BY e.seq DESC LIMIT 1), ''),
		       COALESCE(EXTRACT(EPOCH FROM (now() - (SELECT min(e.created_at) FROM events e WHERE e.run_id = r.id)))::float8, 0)
		FROM runs r
		ORDER BY (SELECT min(e.created_at) FROM events e WHERE e.run_id = r.id) DESC NULLS LAST
		LIMIT 20`)
	if err != nil {
		return nil, err
	}
	for rr.Next() {
		var r runRow
		if err := rr.Scan(&r.ID, &r.Status, &r.Events, &r.LastEvent, &r.Age); err != nil {
			rr.Close()
			return nil, err
		}
		st.Runs = append(st.Runs, r)
	}
	rr.Close()
	if err := rr.Err(); err != nil {
		return nil, err
	}

	// tasks that are queued, leased or failed
	tr, err := pool.Query(ctx, `
		SELECT t.run_id::text, t.step_id, t.status, t.attempt,
		       COALESCE(t.lease_owner, ''),
		       COALESCE(EXTRACT(EPOCH FROM (t.lease_expires_at - now()))::float8, 0),
		       EXTRACT(EPOCH FROM (t.visible_at - now()))::float8
		FROM tasks t
		WHERE t.status IN ('queued', 'leased', 'failed')
		ORDER BY CASE t.status WHEN 'leased' THEN 0 WHEN 'queued' THEN 1 ELSE 2 END, t.visible_at
		LIMIT 30`)
	if err != nil {
		return nil, err
	}
	for tr.Next() {
		var t taskRow
		if err := tr.Scan(&t.RunID, &t.Step, &t.Status, &t.Attempt, &t.LeaseOwner, &t.LeaseLeft, &t.VisibleIn); err != nil {
			tr.Close()
			return nil, err
		}
		st.Tasks = append(st.Tasks, t)
	}
	tr.Close()
	if err := tr.Err(); err != nil {
		return nil, err
	}

	// latest events
	er, err := pool.Query(ctx, `
		SELECT run_id::text, seq, type, COALESCE(step_id, ''), COALESCE(payload::text, ''),
		       EXTRACT(EPOCH FROM (now() - created_at))::float8
		FROM events
		ORDER BY created_at DESC, seq DESC
		LIMIT 15`)
	if err != nil {
		return nil, err
	}
	for er.Next() {
		var e eventRow
		if err := er.Scan(&e.RunID, &e.Seq, &e.Type, &e.Step, &e.Payload, &e.Age); err != nil {
			er.Close()
			return nil, err
		}
		st.Events = append(st.Events, e)
	}
	er.Close()
	if err := er.Err(); err != nil {
		return nil, err
	}

	return st, nil
}

// serveView starts the live view on addr (use 127.0.0.1:8080 so only this machine can reach it).
func serveView(pool *pgxpool.Pool, addr string) error {
	mux := http.NewServeMux()

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write([]byte(viewHTML))
	})

	mux.HandleFunc("/api/state", func(w http.ResponseWriter, r *http.Request) {
		st, err := loadViewState(r.Context(), pool)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		json.NewEncoder(w).Encode(st)
	})

	fmt.Println("live view on http://" + addr + "  (Ctrl+C to stop)")
	return http.ListenAndServe(addr, mux)
}

// The page uses no backticks, because it lives inside a Go raw string.
const viewHTML = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Durable agent platform: live view</title>
<style>
  :root { --bg:#ffffff; --fg:#1f2937; --muted:#6b7280; --line:#e5e7eb; --card:#f9fafb; }
  @media (prefers-color-scheme: dark) {
    :root { --bg:#111827; --fg:#e5e7eb; --muted:#9ca3af; --line:#374151; --card:#1f2937; }
  }
  body { font-family: -apple-system, system-ui, sans-serif; background:var(--bg); color:var(--fg); margin:0; padding:20px; }
  h1 { font-size:20px; margin:0 0 4px; }
  h2 { font-size:14px; margin:22px 0 8px; text-transform:uppercase; letter-spacing:.05em; color:var(--muted); }
  .sub { color:var(--muted); font-size:13px; }
  .cards { display:flex; gap:10px; flex-wrap:wrap; margin-top:12px; }
  .card { background:var(--card); border:1px solid var(--line); border-radius:8px; padding:8px 14px; min-width:90px; }
  .card b { display:block; font-size:22px; }
  .card span { font-size:12px; color:var(--muted); }
  table { border-collapse:collapse; width:100%; font-size:13px; }
  th, td { text-align:left; padding:5px 8px; border-bottom:1px solid var(--line); }
  th { color:var(--muted); font-weight:500; }
  .wrap { overflow-x:auto; }
  .tag { padding:1px 8px; border-radius:10px; font-size:12px; }
  .running { background:#fef3c7; color:#92400e; }
  .completed, .done { background:#d1fae5; color:#065f46; }
  .failed { background:#fee2e2; color:#991b1b; }
  .queued { background:#e5e7eb; color:#374151; }
  .leased { background:#dbeafe; color:#1e40af; }
  .bad { color:#dc2626; font-weight:600; }
  code { font-size:12px; color:var(--muted); }
  #status { float:right; font-size:12px; color:var(--muted); }
</style>
</head>
<body>
<span id="status">connecting...</span>
<h1>Durable agent platform</h1>
<div class="sub">Live view. Refreshes every second.</div>

<div class="cards" id="counts"></div>

<h2>Active tasks</h2>
<div class="wrap"><table id="tasks"></table></div>

<h2>Latest runs</h2>
<div class="wrap"><table id="runs"></table></div>

<h2>Event feed</h2>
<div class="wrap"><table id="events"></table></div>

<script>
function esc(s) {
  return String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}
function tag(status) {
  return '<span class="tag ' + esc(status) + '">' + esc(status) + '</span>';
}
function secs(n) {
  return Math.abs(n) < 10 ? n.toFixed(1) + 's' : Math.round(n) + 's';
}
function card(label, value) {
  return '<div class="card"><b>' + value + '</b><span>' + esc(label) + '</span></div>';
}

function render(s) {
  var rc = s.run_counts, tc = s.task_counts;
  document.getElementById('counts').innerHTML =
    card('runs running', rc.running || 0) +
    card('runs completed', rc.completed || 0) +
    card('runs failed', rc.failed || 0) +
    card('tasks queued', tc.queued || 0) +
    card('tasks leased', tc.leased || 0) +
    card('tasks done', tc.done || 0) +
    card('tasks failed', tc.failed || 0);

  var t = '<tr><th>run</th><th>step</th><th>status</th><th>attempt</th><th>worker</th><th>timing</th></tr>';
  s.tasks.forEach(function (x) {
    var timing = '';
    if (x.status === 'leased') {
      timing = x.lease_left_seconds < 0
        ? '<span class="bad">lease expired ' + secs(-x.lease_left_seconds) + ' ago</span>'
        : 'lease expires in ' + secs(x.lease_left_seconds);
    } else if (x.status === 'queued' && x.visible_in_seconds > 0) {
      timing = 'retry in ' + secs(x.visible_in_seconds);
    }
    t += '<tr><td><code>' + esc(x.run_id.slice(0, 8)) + '</code></td><td>' + esc(x.step) + '</td><td>' +
      tag(x.status) + '</td><td>' + x.attempt + '</td><td>' + esc(x.lease_owner) + '</td><td>' + timing + '</td></tr>';
  });
  if (!s.tasks.length) t += '<tr><td colspan="6">nothing active</td></tr>';
  document.getElementById('tasks').innerHTML = t;

  var r = '<tr><th>run</th><th>status</th><th>events</th><th>last event</th><th>age</th></tr>';
  s.runs.forEach(function (x) {
    r += '<tr><td><code>' + esc(x.id.slice(0, 8)) + '</code></td><td>' + tag(x.status) + '</td><td>' +
      x.events + '</td><td>' + esc(x.last_event) + '</td><td>' + secs(x.age_seconds) + '</td></tr>';
  });
  if (!s.runs.length) r += '<tr><td colspan="5">no runs yet</td></tr>';
  document.getElementById('runs').innerHTML = r;

  var e = '<tr><th>age</th><th>run</th><th>#</th><th>event</th><th>step</th><th>payload</th></tr>';
  s.events.forEach(function (x) {
    var cls = (x.type.indexOf('FAILED') >= 0 || x.type === 'LEASE_EXPIRED') ? ' class="bad"' : '';
    e += '<tr><td>' + secs(x.age_seconds) + '</td><td><code>' + esc(x.run_id.slice(0, 8)) + '</code></td><td>' +
      x.seq + '</td><td' + cls + '>' + esc(x.type) + '</td><td>' + esc(x.step) + '</td><td><code>' + esc(x.payload) + '</code></td></tr>';
  });
  if (!s.events.length) e += '<tr><td colspan="6">no events yet</td></tr>';
  document.getElementById('events').innerHTML = e;
}

function tick() {
  fetch('/api/state')
    .then(function (res) { return res.json(); })
    .then(function (s) {
      render(s);
      document.getElementById('status').textContent = 'live';
    })
    .catch(function () {
      document.getElementById('status').textContent = 'disconnected';
    });
}
tick();
setInterval(tick, 1000);
</script>
</body>
</html>`
