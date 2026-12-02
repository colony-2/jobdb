package runtimetestopts

import "github.com/colony-2/jobdb/pkg/jobdb"

// SQLite opts a conformance fixture into SQLite-specific boundaries, including over HTTP.
type SQLite struct{ jobdb.ConsumerRuntime }

func Unwrap(runtime jobdb.ConsumerRuntime) (jobdb.ConsumerRuntime, bool) {
	if sqlite, ok := runtime.(SQLite); ok {
		return sqlite.ConsumerRuntime, true
	}
	return runtime, false
}
