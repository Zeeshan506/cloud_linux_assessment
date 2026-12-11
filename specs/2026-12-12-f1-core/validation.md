# F1 validation (no PASS pre-filled; evidence by implementer, QA independent)
| Req | automated check | result |
| R1 | go test ./internal/filter (TestClassify, TestCacheAboveDocRoot...) | Pending QA |
| R2 | go test ./internal/job (TestBuild, TestRevalidate) | Pending QA |
| R3 | go test ./internal/job -run Symlink; scanner TestPrepareDropsExternalSymlink | Pending QA |
| R4 | go test -race ./internal/queue | Pending QA |
| R5 | go test -race ./internal/scanner (busy, loss, ack timeout, dup paths FIFO, verdicts, bad_request, late scanner) | Pending QA |
| R6 | go test -race -v -run RealStub ./internal/scanner (python3 -I challenge scanner --rate 1 --queue-size 1) | Pending QA |
Gate: cd detector && gofmt -l . (empty) && go vet ./... && go test -race ./... && CGO_ENABLED=0 go build ./...
Known gaps: no persistent queue; unknown ack reasons treated as non-retryable; no dedup; cmd wiring not done; stub flap drops accepted jobs scanner-side (not detectable).
Independent QA: Pending. Manual acceptance: Pending.
