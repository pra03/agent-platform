-- Invariant checks for the durable workflow engine.
-- Each SELECT returns the VIOLATIONS of one rule. No rows at all = healthy.

-- 1. No run is stuck as 'running' (only meaningful once the system has settled)
SELECT 'run still running' AS violation, id::text AS detail
FROM runs
WHERE status = 'running'

UNION ALL
-- 2. No step is completed twice for the same run
SELECT 'duplicate step completion', run_id::text || ' ' || step_id
FROM events
WHERE type = 'STEP_COMPLETED'
GROUP BY run_id, step_id
HAVING count(*) > 1

UNION ALL
-- 3. Event numbers run 1..N with no gaps
SELECT 'event sequence gap', run_id::text
FROM events
GROUP BY run_id
HAVING min(seq) <> 1 OR max(seq) <> count(*)

UNION ALL
-- 4. A completed run has exactly 3 completed steps
SELECT 'completed run without 3 completed steps', r.id::text
FROM runs r
WHERE r.status = 'completed'
  AND (SELECT count(*) FROM events e
       WHERE e.run_id = r.id AND e.type = 'STEP_COMPLETED') <> 3

UNION ALL
-- 5. A finished run has no queued or leased tasks left
SELECT 'leftover task on finished run', t.run_id::text || ' ' || t.step_id || ' ' || t.status
FROM tasks t
JOIN runs r ON r.id = t.run_id
WHERE r.status IN ('completed', 'failed')
  AND t.status IN ('queued', 'leased')

UNION ALL
-- 6. A finished run has its terminal event
SELECT 'finished run missing terminal event', r.id::text
FROM runs r
WHERE (r.status = 'completed'
       AND NOT EXISTS (SELECT 1 FROM events e WHERE e.run_id = r.id AND e.type = 'RUN_COMPLETED'))
   OR (r.status = 'failed'
       AND NOT EXISTS (SELECT 1 FROM events e WHERE e.run_id = r.id AND e.type = 'RUN_FAILED'));