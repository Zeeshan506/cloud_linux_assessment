// Package state is the durable, version-aware heart of the Phase 2 detector.
//
// FROZEN INTERFACE (D-031). Owner of the implementation: W1 (journal + state machine).
// Consumers: W2 (pacer/client) uses Lease/Ack/Release/Drop; W3 (reconcile/pipeline) uses
// Observe/Deleted/Known/ForEachKnown. Each path has these concepts:
//
//	known/latest observed version  - newest Version seen (live event or reconcile), by StatAt
//	pending version                - newest version not yet acknowledged (eligible at EligibleAt)
//	in-flight version              - version handed out by Lease and not yet resolved
//	last acknowledged version      - scanner accepted it (delivery = acknowledgement)
//
// Rules the implementation MUST keep:
//   - Ack(it) clears pending only if pending.Ver == it.Ver; an ack of an older version never
//     clears a newer pending one (the newer one stays pending).
//   - Lease identity is Item.Ver as leased: Ack/Release/Drop act on the held lease only if it.Ver
//     equals the leased version. On Ack the acknowledged version is SentVer (Ver if zero); pending is
//     cleared iff pending.Ver equals it, so a file sent as a newer v2 clears a pending v2 (no duplicate).
//   - Observe with Change.StatAt older than the latest observation of that path is ignored
//     (stale reconcile result must not overwrite a newer live event).
//   - Observe of a version equal to the last acknowledged/in-flight/pending version is a no-op.
//   - Dedup: first change opens a window W (default 2s); further changes replace the pending
//     version but do not move EligibleAt; after a send the next version is eligible at
//     lastSentAt+W. A change is never discarded, only coalesced into the newest version.
//   - Lease is fair: round-robin across accounts that have an eligible item.
//   - Unacked in-flight work returns to pending after a crash (journal replay).
//   - Storage failures never lose work silently: Health() reports them, work stays in memory.
package state

import (
	"time"

	"cldetector/internal/model"
)

// Change is one observation of a relevant file (live event or reconciliation walk).
type Change struct {
	Path       string
	Ver        model.Version
	Reason     string  // created|modified|replaced
	ObservedAt float64 // unix seconds (job.observed_at)
	StatAt     int64   // unix ns when the lstat producing Ver was taken (ordering key)
	// Priority is the scheduling class: 0 = live event (default), 1 = bulk/reconcile. Within an
	// account, eligible items lease by lower Priority first, then earliest eligibility. A Priority 0
	// Observe upgrades a path pending at 1; a Priority 1 Observe never downgrades a pending 0.
	Priority int
}

// Item is a unit of scanner work leased from the store.
type Item struct {
	Path       string
	Account    string // first path element below the root (fairness key)
	Reason     string
	Ver        model.Version // version this lease represents (lease identity; the client must not change it)
	SentVer    model.Version // version actually put on the wire; zero means Ver
	ObservedAt float64
	Attempts   int
}

// Stats are cheap counters for diagnostics (P2-13).
type Stats struct {
	Pending, InFlight, Known, Accounts            int
	Observed, Coalesced, Acked, Released, Dropped int64
	JournalBytes                                  int64
	Replayed                                      int // pending items recovered at open
}

// Store is the durable state machine. All methods are safe for concurrent use.
type Store interface {
	// Observe records the newest version of a path. Returns once the record is queued for the
	// journal's group commit (durable within the sync interval); a persistence failure is
	// reported via Health, never by dropping the change.
	Observe(c Change)
	// Deleted forgets a path that no longer exists (pending dropped; an in-flight lease may finish).
	Deleted(path string)
	// DeletedAt is Deleted conditioned on ordering: it applies only if statAt (unix ns, taken BEFORE
	// the lstat that reported the path gone) >= the entry's latest observation StatAt. A newer
	// Observe that raced in after that lstat survives.
	DeletedAt(path string, statAt int64)
	// Known returns the newest observed version (pending, in-flight or acknowledged).
	Known(path string) (model.Version, bool)
	// ForEachKnown iterates every tracked path (for deletion detection during reconcile).
	ForEachKnown(fn func(path string, v model.Version))
	// Lease hands out the next eligible item round-robin across accounts. If none is eligible it
	// returns ok=false and the time to wake (zero if nothing is pending at all).
	Lease(now time.Time) (it Item, ok bool, wake time.Time)
	// Ack records scanner acceptance of it.Ver (see rules above).
	Ack(it Item)
	// Release returns a leased item to pending, eligible again at retryAt (busy/uncertain).
	Release(it Item, retryAt time.Time)
	// Drop permanently abandons a leased item (bad_request / file gone).
	Drop(it Item)
	// Wake delivers a value when new work becomes eligible sooner than a previously returned wake time.
	Wake() <-chan struct{}
	// Baseline reports whether a persisted inventory existed when the store was opened
	// (false = first-ever launch: reconcile must submit every existing relevant file).
	Baseline() bool
	// MarkReconciled persists that a full reconciliation completed (sets Baseline for next launch).
	MarkReconciled(at time.Time)
	Stats() Stats
	// Health returns nil or the latest storage error (ENOSPC, EIO, ...). Sticky until persistence recovers.
	Health() error
	Close() error
}
