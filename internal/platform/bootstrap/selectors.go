package bootstrap

import (
	"fmt"
	"strings"
)

const (
	workerIngest     = "ingest"
	workerAccess     = "access"
	workerRelay      = "relay"
	workerCheckpoint = "checkpoint"
	workerArchive    = "archive"
	workerExport     = "export"
	workerRetention  = "retention"
)

// Workers says which loops the worker runs (KIROKU_WORKERS).
type Workers struct {
	Ingest     bool
	Access     bool
	Relay      bool
	Checkpoint bool
	Archive    bool
	Export     bool
	Retention  bool
}

// goesThroughTenants is true for the workers that run once per tenant on the jobs role (ADR 07, ADR 21).
func (w Workers) goesThroughTenants() bool {
	return w.Relay || w.Checkpoint || w.Archive || w.Export
}

func (w Workers) needsKafka() bool {
	return w.Ingest || w.Access || w.Relay
}

func (w Workers) isEmpty() bool {
	return w == Workers{}
}

func ParseWorkers(values []string) (Workers, error) {
	var w Workers
	for _, value := range values {
		switch strings.TrimSpace(value) {
		case workerIngest:
			w.Ingest = true
		case workerAccess:
			w.Access = true
		case workerRelay:
			w.Relay = true
		case workerCheckpoint:
			w.Checkpoint = true
		case workerArchive:
			w.Archive = true
		case workerExport:
			w.Export = true
		case workerRetention:
			w.Retention = true
		default:
			return Workers{}, fmt.Errorf("invalid KIROKU_WORKERS value %q, expected a list of ingest, access, relay, checkpoint, archive, export and retention", value)
		}
	}
	if w.isEmpty() {
		return Workers{}, fmt.Errorf("KIROKU_WORKERS names no worker")
	}
	return w, nil
}
