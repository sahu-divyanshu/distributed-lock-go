// ============================================================
// Distributed Lock Demo — worker.go
// ============================================================
//
// All three phases live in this single file.
// Controlled by the PHASE environment variable:
//
//   PHASE=1 go run worker.go   ← race condition (no lock)
//   PHASE=2 go run worker.go   ← SETNX lock  (safe acquire + TTL)
//   PHASE=3 go run worker.go   ← Lua atomic release (owns-before-delete)
//
// Run three terminals simultaneously to observe each phase.
// Each terminal is a "separate server" — same binary, different OS process.
// ============================================================

package main

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// ─────────────────────────────────────────────────────────────────────────────
// Configuration
// ─────────────────────────────────────────────────────────────────────────────

const (
	valkyURL = "redis://localhost:6379/2" // DB 2 — won't collide with other demos

	lockKey    = "lock:daily_invoice_job"
	lockTTL    = 15 * time.Second // lock expires after 15 s even if worker crashes
	jobDelay   = 5 * time.Second  // simulates how long the job takes
)

// Fake invoices — every worker sees the same list.
// In production this would be a DB query result.
var invoices = []struct {
	ID     int
	Amount float64
	Name   string
}{
	{101, 299.99, "Acme Corp"},
	{102, 1500.00, "Globex Industries"},
	{103, 87.50, "Initech"},
	{104, 4200.00, "Umbrella Ltd"},
	{105, 350.00, "Hooli"},
}

// ─────────────────────────────────────────────────────────────────────────────
// Helpers
// ─────────────────────────────────────────────────────────────────────────────

// workerID uniquely identifies this OS process.
// Uses PID + a random suffix so two quick restarts don't collide.
func workerID() string {
	return fmt.Sprintf("worker-%d-%04d", os.Getpid(), rand.Intn(9999))
}

func banner(phase int, id string) {
	labels := map[int]string{
		1: "Phase 1 — NO LOCK  (race condition)",
		2: "Phase 2 — SETNX    (safe acquire + TTL)",
		3: "Phase 3 — Lua CAS  (atomic release)",
	}
	fmt.Println("═══════════════════════════════════════════════════")
	fmt.Printf("  %s\n", labels[phase])
	fmt.Printf("  Worker ID : %s\n", id)
	fmt.Printf("  PID       : %d\n", os.Getpid())
	fmt.Println("═══════════════════════════════════════════════════")
}

func processInvoices(id string) {
	fmt.Printf("\n  [%s] 🚀 Starting invoice processing...\n", id)
	for _, inv := range invoices {
		time.Sleep(200 * time.Millisecond) // simulate per-invoice work
		fmt.Printf("  [%s]   💸  Invoice #%d  %-20s  $%.2f  → CHARGED\n",
			id, inv.ID, inv.Name, inv.Amount)
	}
	fmt.Printf("  [%s] ✅  All %d invoices processed.\n\n", id, len(invoices))
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase 1 — No lock at all
// ─────────────────────────────────────────────────────────────────────────────
//
// Every worker runs the full job unconditionally.
// Three terminals = three workers = customers billed three times.
// ─────────────────────────────────────────────────────────────────────────────

func phase1(id string) {
	fmt.Printf("\n  [%s] No lock check — processing immediately.\n", id)
	processInvoices(id)
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase 2 — SETNX acquire + TTL
// ─────────────────────────────────────────────────────────────────────────────
//
// SET key value NX PX ttl_ms
//   NX  = only set if the key does NOT exist (SetNX semantics)
//   PX  = expiry in milliseconds (ensures lock is released even if worker dies)
//
// Returns true  → this worker owns the lock, proceed
// Returns false → another worker holds the lock, abort
//
// ⚠️  STILL HAS ONE BUG — addressed in Phase 3:
//     After the job finishes we do a plain DEL.
//     If the job took longer than lockTTL, our lock expired and was re-acquired
//     by Worker B. Our DEL now deletes Worker B's lock. Disaster.
// ─────────────────────────────────────────────────────────────────────────────

func phase2(ctx context.Context, rdb *redis.Client, id string) {
	fmt.Printf("\n  [%s] Attempting to acquire lock '%s'...\n", id, lockKey)

	// SET lockKey workerID NX PX <ttl_ms>
	// go-redis SetNX maps directly to this command.
	acquired, err := rdb.SetNX(ctx, lockKey, id, lockTTL).Result()
	if err != nil {
		fmt.Printf("  [%s] ❌  Valkey error: %v\n", id, err)
		return
	}

	if !acquired {
		// Read who owns it for a clearer log message
		owner, _ := rdb.Get(ctx, lockKey).Result()
		fmt.Printf("  [%s] 🔒  Lock held by [%s] — aborting. Job already running elsewhere.\n",
			id, owner)
		return
	}

	// ── We own the lock ──────────────────────────────────────────────────────
	fmt.Printf("  [%s] ✅  Lock acquired (TTL=%s). Processing...\n", id, lockTTL)
	processInvoices(id)

	// ⚠️  Unsafe plain DEL — could delete another worker's lock if we ran slow
	deleted, err := rdb.Del(ctx, lockKey).Result()
	if err != nil || deleted == 0 {
		fmt.Printf("  [%s] ⚠️   Lock was already gone (TTL expired during job?)\n", id)
	} else {
		fmt.Printf("  [%s] 🔓  Lock released.\n", id)
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase 3 — Lua atomic release (Check-And-Delete)
// ─────────────────────────────────────────────────────────────────────────────
//
// Problem with Phase 2's plain DEL:
//
//   t=0   Worker A: SET lock "worker-A" NX PX 15000   → acquired
//   t=14  Worker A: job still running... lock about to expire
//   t=15  Valkey:   lock TTL expires — key deleted
//   t=15  Worker B: SET lock "worker-B" NX PX 15000   → acquired (new owner!)
//   t=16  Worker A: job finishes → DEL lock            → deletes Worker B's lock!
//   t=16  Worker C: SET lock "worker-C" NX PX 15000   → acquired
//   t=16  Worker B and C both run the job              → DOUBLE BILLING AGAIN
//
// Fix — the lock value is the worker's unique ID.
// Before deleting, atomically check "is this lock still mine?":
//
//   if redis.call("GET", KEYS[1]) == ARGV[1] then
//       return redis.call("DEL", KEYS[1])
//   else
//       return 0
//   end
//
// This GET + conditional DEL must be ATOMIC — that's why it must be a
// Lua script executed via EVAL. You cannot do GET then DEL in application
// code because another worker could acquire between your GET and your DEL.
// ─────────────────────────────────────────────────────────────────────────────

// The Lua script.  KEYS[1] = lock key.  ARGV[1] = this worker's unique ID.
const luaRelease = `
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
else
    return 0
end
`

func phase3(ctx context.Context, rdb *redis.Client, id string) {
	fmt.Printf("\n  [%s] Attempting to acquire lock '%s'...\n", id, lockKey)

	// Acquire — identical to Phase 2
	acquired, err := rdb.SetNX(ctx, lockKey, id, lockTTL).Result()
	if err != nil {
		fmt.Printf("  [%s] ❌  Valkey error: %v\n", id, err)
		return
	}

	if !acquired {
		owner, _ := rdb.Get(ctx, lockKey).Result()
		fmt.Printf("  [%s] 🔒  Lock held by [%s] — aborting.\n", id, owner)
		return
	}

	fmt.Printf("  [%s] ✅  Lock acquired (TTL=%s). Processing...\n", id, lockTTL)

	// ── Simulate a long job to demonstrate Phase 3 protection ───────────────
	// In the demo we keep it within the TTL.
	// To manually test the "job outlives TTL" case, set jobDelay > lockTTL
	// in the constants above and watch the Lua script return 0 (skipped DEL).
	processInvoices(id)

	// ── Atomic release via Lua ───────────────────────────────────────────────
	fmt.Printf("  [%s] Releasing lock atomically (Lua check-and-delete)...\n", id)

	result, err := rdb.Eval(ctx, luaRelease, []string{lockKey}, id).Int64()
	if err != nil {
		fmt.Printf("  [%s] ❌  Lua eval error: %v\n", id, err)
		return
	}

	switch result {
	case 1:
		// DEL was executed — we still owned the lock
		fmt.Printf("  [%s] 🔓  Lock released (Lua confirmed ownership — DEL executed).\n", id)
	case 0:
		// GET returned a different value — we no longer own the lock
		// This means: our job outlived the TTL, lock expired, another worker acquired it.
		// We correctly skip the DEL and do NOT evict the new owner.
		currentOwner, _ := rdb.Get(ctx, lockKey).Result()
		fmt.Printf("  [%s] ⚠️   Lock NOT released — we no longer own it.\n", id)
		fmt.Printf("  [%s]     Current owner: [%s]\n", id, currentOwner)
		fmt.Printf("  [%s]     Lua returned 0 → DEL was skipped. New owner is safe.\n", id)
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// Main
// ─────────────────────────────────────────────────────────────────────────────

func main() {
	// Read PHASE from env — default to 3 (safest demo)
	phase := 3
	if p := os.Getenv("PHASE"); p != "" {
		if n, err := strconv.Atoi(p); err == nil {
			phase = n
		}
	}

	id := workerID()
	banner(phase, id)

	// Small random jitter so all three terminals don't hit Valkey at the
	// exact same nanosecond (makes the race more realistic in Phase 1).
	jitter := time.Duration(rand.Intn(200)) * time.Millisecond
	fmt.Printf("  Waiting %v jitter before starting...\n", jitter)
	time.Sleep(jitter)

	ctx := context.Background()

	if phase == 1 {
		phase1(id)
		return
	}

	// Phases 2 and 3 need a Valkey connection
	opt, err := redis.ParseURL(valkyURL)
	if err != nil {
		fmt.Printf("Bad Valkey URL: %v\n", err)
		os.Exit(1)
	}
	rdb := redis.NewClient(opt)
	defer rdb.Close()

	if err := rdb.Ping(ctx).Err(); err != nil {
		fmt.Printf("Cannot reach Valkey at %s: %v\n", valkyURL, err)
		fmt.Println("Is Valkey running?  →  sudo systemctl start valkey")
		os.Exit(1)
	}

	// Clean up any leftover lock from a previous crashed run
	if phase >= 2 {
		fmt.Printf("  Checking for stale lock...")
		ttl, _ := rdb.TTL(ctx, lockKey).Result()
		if ttl > 0 {
			fmt.Printf(" found (TTL=%s remaining). Waiting for it to expire or be released.\n", ttl)
		} else {
			fmt.Printf(" none.\n")
		}
	}

	switch phase {
	case 2:
		phase2(ctx, rdb, id)
	case 3:
		phase3(ctx, rdb, id)
	default:
		fmt.Printf("Unknown PHASE=%d. Use 1, 2, or 3.\n", phase)
		os.Exit(1)
	}
}