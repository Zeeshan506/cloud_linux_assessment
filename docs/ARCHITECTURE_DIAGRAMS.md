# Architecture diagrams

Diagrams use [Mermaid](https://mermaid.js.org/) and render on GitHub. They describe the **final (Phase 2) architecture** of the detector in [`detector/`](../detector/). Text version with measurements: [`detector/docs/ARCHITECTURE.md`](../detector/docs/ARCHITECTURE.md).

## 1. End-to-end data flow

```mermaid
flowchart LR
    FS[("Customer filesystem<br/>/home/*/public_html")]
    subgraph Detector["detector (single Go process)"]
        EV["Event backend<br/>fanotify (filesystem mark)<br/>or inotify (per-directory)"]
        PIPE["Pipeline<br/>relevance rules, +x tracking,<br/>wait-for-close-write"]
        REC["Reconciler<br/>first launch / restart / overflow<br/>(own goroutine, paced)"]
        STORE[("Durable state store<br/>journal + snapshot<br/>pending / in-flight / acked<br/>per-path dedup window")]
        SCHED["Fair scheduler<br/>round-robin per account<br/>live changes before baseline"]
        PACER["Adaptive pacer<br/>AIMD + growing hold-off"]
        CLIENT["Scanner client<br/>one persistent UNIX socket"]
    end
    SCAN[("Scanner<br/>NDJSON over UNIX socket")]

    FS -- "kernel events" --> EV
    EV -- "normalized events<br/>(reader never blocks)" --> PIPE
    EV -. "queue overflow" .-> REC
    PIPE -- "Observe(version)" --> STORE
    REC -- "Observe(version, bulk priority)" --> STORE
    STORE --> SCHED --> PACER --> CLIENT
    CLIENT -- "job" --> SCAN
    SCAN -- "ack: accepted / busy / bad_request" --> CLIENT
    CLIENT -- "Ack / Release / Drop" --> STORE
```

## 2. Life of one file version in the state store

```mermaid
stateDiagram-v2
    [*] --> Pending: Observe version, journaled by group commit
    Pending --> Pending: newer change inside the dedup window replaces the version, eligibility unchanged
    Pending --> Eligible: window elapsed
    Eligible --> InFlight: Lease (fair round-robin) plus pacer token
    InFlight --> Acked: scanner accepted (Ack clears pending only if it is that version)
    InFlight --> Pending: busy or connection lost, Release with retryAt, version kept
    InFlight --> Pending: newer version observed meanwhile
    Pending --> [*]: Deleted (file gone)
    Acked --> Pending: later change, eligible lastSent + window
    Acked --> [*]
```

## 3. Delivery with a busy response and a crash

```mermaid
sequenceDiagram
    participant S as State store (journal)
    participant C as Scanner client
    participant P as Pacer
    participant X as Scanner
    S->>C: Lease(item, Ver = v1)
    C->>P: Wait (token)
    C->>X: {"path","reason","size","mtime","observed_at"}
    X-->>C: {"accepted":false,"reason":"busy"}
    C->>S: Release(item, retryAt)
    C->>P: OnBusy: halve rate, hold-off
    Note over S: item stays pending on disk
    Note over C,S: process killed (SIGKILL) here
    S->>S: restart: replay journal, pending restored
    S->>C: Lease(item) again (latest version)
    C->>X: job
    X-->>C: {"accepted":true}
    C->>S: Ack(item, SentVer) — journaled
```

## 4. Reconciliation (startup, restart and overflow)

```mermaid
flowchart TD
    T["Trigger: startup | restart | kernel queue overflow"] --> Q{"walk already running?"}
    Q -- yes --> A["mark 'run once more' (coalesced)"]
    Q -- no --> W["walk tree, never following symlinks<br/>stamp time BEFORE each lstat"]
    W --> B{"persisted baseline?"}
    B -- "no (first launch)" --> ALL["Observe every relevant file<br/>(bulk priority)"]
    B -- yes --> CMP["compare version with store<br/>Observe only new / changed"]
    ALL --> D["paths in store but gone from disk<br/>re-check, then DeletedAt(timestamp)"]
    CMP --> D
    D --> OK{"walk completed?"}
    OK -- yes --> M["MarkReconciled (baseline now persisted)"]
    OK -- "no (error / cancel)" --> R["no baseline mark; retried next trigger"]
    A -.-> W
```
A stale walk result can never overwrite a newer live event: the store ignores any observation whose lstat timestamp is older than the one it already holds.

## 5. How the project evolved

```mermaid
flowchart LR
    P0["Phase 0<br/>baseline probes<br/>fanotify vs inotify,<br/>Go static delivery"] --> P1["Phase 1<br/>in-memory queue<br/>detect + submit + retry<br/>(102/110 internal score)"]
    P1 --> P2["Phase 2<br/>durable journal, version-aware dedup,<br/>adaptive pacing, fairness,<br/>reconciliation, overflow recovery<br/>(submitted: f4bde56)"]
    P2 --> P3["Phase 3<br/>capacity estimate<br/>(analysis only)"]
```
