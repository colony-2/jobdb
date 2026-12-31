package secretsutil

import (
	"encoding/json"
	"unicode/utf8"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

// CellAdminValue is the private wire envelope; public write requests redact formatting.
type CellAdminValue struct {
	Value string `json:"value"`
}

type CellAdminInventory struct {
	Overrides []jobdb.CellSecretOverride `json:"overrides"`
}

func CellAdminSegment(value string) bool {
	return value != "" && utf8.ValidString(value)
}

func CellAdminRevision(value string) bool {
	if len(value) == 0 || len(value) > 128 {
		return false
	}
	for _, char := range value {
		if !(char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' || char == '-' || char == '_') {
			return false
		}
	}
	return true
}

func CellAdminName(name, revision string, limit int64) error {
	if !CellAdminSegment(name) || revision != "" && !CellAdminRevision(revision) {
		return jobdb.ErrInvalidSecretRequest
	}
	return CellAdminBound(int64(len(name)), limit)
}

func CellAdminBound(size, limit int64) error {
	if size > limit {
		return jobdb.ErrSecretRequestTooLarge
	}
	return nil
}

func CellAdminWrite(req jobdb.SetCellSecretOverrideRequest, limit int64) ([]byte, error) {
	if !utf8.ValidString(req.Value) || req.IfAbsent && req.ExpectedRevision != "" {
		return nil, jobdb.ErrInvalidSecretRequest
	}
	if err := CellAdminName(req.Name, req.ExpectedRevision, limit); err != nil {
		return nil, err
	}
	if err := CellAdminBound(int64(len(req.Value)), limit); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(CellAdminValue{Value: req.Value})
	if err != nil {
		return nil, jobdb.ErrInvalidSecretRequest
	}
	return raw, CellAdminBound(int64(len(raw)), limit)
}
