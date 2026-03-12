# Distributed Locking in Go with Valkey

A demonstration of distributed coordination across multiple OS processes to prevent race conditions in horizontally scaled systems.

## 🧪 The Three Phases

### Phase 1: No Locking (Broken)
All workers attempt to process invoices simultaneously, leading to data corruption and over-billing.

### Phase 2: SETNX (Acquire + TTL)
Uses Valkey `SET ... NX PX` to ensure only one worker can acquire the lock. Provides a TTL to prevent deadlocks if a worker crashes.

### Phase 3: Lua Atomic Release (The Fix)
Uses an atomic Lua script to ensure a worker **only deletes the lock if it still owns it**. This prevents the "Lock Theft" bug where a slow worker deletes a new lock held by someone else.

## 🛠 Running the Stress Test
Run all three workers simultaneously to trigger the race:
```bash
go build -o worker
PHASE=3 ./worker & PHASE=3 ./worker & PHASE=3 ./worker & wait
