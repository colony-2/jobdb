package jobdb

import "errors"

// OpenMode selects access to existing runtime storage, without granting authorization.
// Neither mode creates, installs, upgrades, or repairs storage.
type OpenMode string

const (
	// OpenReadOnly allows reads and internal coordination, but no change to stored data.
	OpenReadOnly OpenMode = "readonly"
	// OpenReadWrite allows authorized mutations after opening existing storage.
	OpenReadWrite OpenMode = "readwrite"
)

// ErrReadOnly indicates an attempted mutation through a read-only runtime.
var ErrReadOnly = errors.New("jobdb runtime is read-only")
