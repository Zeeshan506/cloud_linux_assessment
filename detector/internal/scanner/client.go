// Package scanner owns the single persistent UNIX socket connection to the scanner.
package scanner

import (
	"context"

	"cldetector/internal/model"
)

// Result of one submission attempt.
type Result int

const (
	Accepted  Result = iota // {"accepted":true}
	Busy                    // {"accepted":false,"reason":"busy"}: retry later
	Rejected                // bad_request: job invalid, do not retry
	Uncertain               // connection failure before ack: requeue
)

// Submitter sends jobs; acks are matched FIFO per connection, verdict lines are skipped.
type Submitter interface {
	Submit(ctx context.Context, j model.Job) Result
}
