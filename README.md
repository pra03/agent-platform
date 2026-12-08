# Durable AI Agent Platform

A learning project: a workflow engine for LLM agents that survives crashes.
Built in Go with Postgres.

## Run locally

    docker compose up -d
    docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U app -d agents < migrations/001_init.sql
    go run ./cmd/worker create
    go run ./cmd/worker claim worker-A

## What's built so far

- Event log, task queue and runs in Postgres
- Transactional run creation
- Task claiming with SKIP LOCKED
- Lease reaper for crashed workers