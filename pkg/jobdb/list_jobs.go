package jobdb

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// DependencyWaitSummary identifies a persisted pending wait without evaluating
// dependency targets or candidate jobs. It is absent once the stored wait is
// terminal or its deadline has elapsed.
type DependencyWaitSummary struct {
	WaitID   string     `json:"waitId"`
	Deadline *time.Time `json:"deadline,omitempty"`
}

// JobSummary projects stored job fields without loading additional memberships
// or evaluated dependency explanations. Client payloads and execution state are
// returned in full from the same listing snapshot.
type JobSummary struct {
	Superseded       string                      `json:"superseded,omitempty"`
	ExtendedMetadata map[string]JobMetadataEntry `json:"extendedMetadata,omitempty"`
	// ExtendedMetadataComplete has the same meaning as on JobInfo.
	ExtendedMetadataComplete bool `json:"-"`
	AppendKey                string
	RecordKind               JobRecordKind
	TerminalFailure          *GoalFailure
	Cell                     string
	CellID                   string
	CellRepo                 string
	BlockingWaitSummary      *DependencyWaitSummary
	// Deprecated: use GetJob or GetDependencyWait. Not populated by compact lists.
	BlockingWait *DependencyWaitInfo
	JobKey       JobKey
	Status       JobStatus
	// CompletionStatus is the persisted terminal outcome, independent of Status.
	// Empty means unavailable; unfamiliar values must be preserved.
	CompletionStatus string
	// CompletionDetail is the persisted completion detail; empty is valid.
	CompletionDetail string
	JobType          string
	NextRoute        *Route
	// WaitFor contains stored prerequisite IDs without resolving their targets.
	WaitFor        []string // JobIds only - all WaitFor jobs must be in same tenant
	AvailableAt    time.Time
	ExpiresAt      *time.Time
	LeaseExpiresAt *time.Time
	// LastLeaseUpdatedAt is the occurrence time of the last successful lease acquisition or renewal, if known.
	LastLeaseUpdatedAt *time.Time
	CancelRequested    bool
	CreatedAt          time.Time
	ArchivedAt         *time.Time
	// ClientPayload is the full opaque payload, paired with its stored revision.
	ClientPayload         json.RawMessage
	ClientPayloadRevision int64
	// ExecutionState includes run policy and stored task-wait coordinates.
	ExecutionState ExecutionState
	Metadata       json.RawMessage
	SchemaHash     string
	ParentJobID    string
}

type JobStore string

const (
	JobStoreActive          JobStore = "ACTIVE"
	JobStoreArchived        JobStore = "ARCHIVED"
	DefaultListJobsPageSize          = 100
	MaxListJobsPageSize              = 200
)

// JobTaskFilter narrows listings to jobs currently waiting on a specific job/task route.
type JobTaskFilter struct {
	JobType  string
	TaskType string
}

// ListJobsRequest filters and paginates the union of active + archived jobs.
// TenantIds must contain at least one tenant ID.
type ListJobsRequest struct {
	// LongPollUntil waits for a nonempty available-routes page, without leasing it.
	// It requires AvailableRoutes and an empty PageToken. Servers may cap the wait.
	LongPollUntil *time.Time `json:",omitempty"`
	AppendKeys    []string
	CellNames     []string
	GoalIDs       []string
	// IncludeHidden includes jobs hidden by DeleteJobs. Direct history lookups
	// use this option so deletion does not break thin clones or references.
	IncludeHidden bool
	TenantIds     []string
	Statuses      []JobStatus
	Stores        []JobStore
	JobTypes      []string
	JobTasks      []JobTaskFilter
	// AvailableRoutes restricts results to jobs currently leaseable through any
	// supplied route, including due alternates. Empty means no availability
	// filter. This intersects all other filters and does not acquire a lease or
	// change NextRoute (the stored route). Use the same routes when acquiring.
	AvailableRoutes []Route
	JobKeys         []JobKey
	ParentJobIDs    []string
	RootOnly        bool
	MetadataFilter  MetadataFilter
	CreatedAfter    *time.Time
	CreatedBefore   *time.Time
	PageSize        int
	PageToken       string
}

type FieldName string

type MetadataFilter interface {
	AndFilter(MetadataFilter) (MetadataFilter, error)
	OrFilter(MetadataFilter) (MetadataFilter, error)
	EqualFilter(FieldName, any) (MetadataFilter, error)
	metadataFilter()
}

type metadataEmpty struct{}
type metadataEqual struct {
	field FieldName
	value any
}
type metadataOr struct {
	field  FieldName
	values []any
}
type metadataAnd struct {
	left  MetadataFilter
	right MetadataFilter
}

type MetadataPredicate struct {
	Path   []string `json:"path"`
	Values []any    `json:"values"`
}

func Metadata() MetadataFilter {
	return metadataEmpty{}
}

func (m metadataEmpty) AndFilter(other MetadataFilter) (MetadataFilter, error) {
	if other == nil {
		return m, nil
	}
	return other, nil
}

func (m metadataEmpty) OrFilter(other MetadataFilter) (MetadataFilter, error) {
	if other == nil {
		return m, nil
	}
	return other, nil
}

func (m metadataEmpty) EqualFilter(field FieldName, value any) (MetadataFilter, error) {
	return newEqualFilter(field, value)
}

func (m metadataEqual) AndFilter(other MetadataFilter) (MetadataFilter, error) {
	if other == nil {
		return m, nil
	}
	return metadataAnd{left: m, right: other}, nil
}

func (m metadataEqual) OrFilter(other MetadataFilter) (MetadataFilter, error) {
	if other == nil {
		return m, nil
	}
	switch o := other.(type) {
	case metadataEqual:
		if m.field != o.field {
			return nil, fmt.Errorf("metadata OR requires matching fields")
		}
		return metadataOr{field: m.field, values: []any{m.value, o.value}}, nil
	case metadataOr:
		if m.field != o.field {
			return nil, fmt.Errorf("metadata OR requires matching fields")
		}
		values := append([]any{m.value}, o.values...)
		return metadataOr{field: m.field, values: values}, nil
	default:
		return nil, fmt.Errorf("metadata OR requires matching fields")
	}
}

func (m metadataEqual) EqualFilter(field FieldName, value any) (MetadataFilter, error) {
	eq, err := newEqualFilter(field, value)
	if err != nil {
		return nil, err
	}
	return metadataAnd{left: m, right: eq}, nil
}

func (m metadataOr) AndFilter(other MetadataFilter) (MetadataFilter, error) {
	if other == nil {
		return m, nil
	}
	return metadataAnd{left: m, right: other}, nil
}

func (m metadataOr) OrFilter(other MetadataFilter) (MetadataFilter, error) {
	if other == nil {
		return m, nil
	}
	switch o := other.(type) {
	case metadataEqual:
		if m.field != o.field {
			return nil, fmt.Errorf("metadata OR requires matching fields")
		}
		return metadataOr{field: m.field, values: append(m.values, o.value)}, nil
	case metadataOr:
		if m.field != o.field {
			return nil, fmt.Errorf("metadata OR requires matching fields")
		}
		return metadataOr{field: m.field, values: append(m.values, o.values...)}, nil
	default:
		return nil, fmt.Errorf("metadata OR requires matching fields")
	}
}

func (m metadataOr) EqualFilter(field FieldName, value any) (MetadataFilter, error) {
	eq, err := newEqualFilter(field, value)
	if err != nil {
		return nil, err
	}
	return metadataAnd{left: m, right: eq}, nil
}

func (m metadataAnd) AndFilter(other MetadataFilter) (MetadataFilter, error) {
	if other == nil {
		return m, nil
	}
	return metadataAnd{left: m, right: other}, nil
}

func (m metadataAnd) OrFilter(other MetadataFilter) (MetadataFilter, error) {
	if other == nil {
		return m, nil
	}
	return nil, fmt.Errorf("metadata OR requires matching fields")
}

func (m metadataAnd) EqualFilter(field FieldName, value any) (MetadataFilter, error) {
	eq, err := newEqualFilter(field, value)
	if err != nil {
		return nil, err
	}
	return metadataAnd{left: m, right: eq}, nil
}

func (metadataEmpty) metadataFilter() {}
func (metadataEqual) metadataFilter() {}
func (metadataOr) metadataFilter()    {}
func (metadataAnd) metadataFilter()   {}

func MetadataPredicates(filter MetadataFilter) ([]MetadataPredicate, error) {
	if filter == nil {
		return nil, nil
	}
	predicates := make([]MetadataPredicate, 0)
	if err := collectMetadataPredicates(filter, &predicates); err != nil {
		return nil, err
	}
	return predicates, nil
}

func collectMetadataPredicates(filter MetadataFilter, out *[]MetadataPredicate) error {
	switch v := filter.(type) {
	case metadataEmpty:
		return nil
	case metadataEqual:
		predicate, err := predicateFromEqual(v.field, []any{v.value})
		if err != nil {
			return err
		}
		*out = append(*out, predicate)
		return nil
	case metadataOr:
		predicate, err := predicateFromEqual(v.field, v.values)
		if err != nil {
			return err
		}
		*out = append(*out, predicate)
		return nil
	case metadataAnd:
		if err := collectMetadataPredicates(v.left, out); err != nil {
			return err
		}
		return collectMetadataPredicates(v.right, out)
	default:
		return fmt.Errorf("unknown metadata filter")
	}
}

func newEqualFilter(field FieldName, value any) (MetadataFilter, error) {
	if err := validateField(field, value); err != nil {
		return nil, err
	}
	return metadataEqual{field: field, value: value}, nil
}

func predicateFromEqual(field FieldName, values []any) (MetadataPredicate, error) {
	if err := validateField(field, values); err != nil {
		return MetadataPredicate{}, err
	}
	clean := make([]any, 0, len(values))
	for _, value := range values {
		if value == nil {
			return MetadataPredicate{}, fmt.Errorf("metadata field %q value is required", field)
		}
		clean = append(clean, value)
	}
	return MetadataPredicate{
		Path:   []string{string(field)},
		Values: clean,
	}, nil
}

func validateField(field FieldName, value any) error {
	name := strings.TrimSpace(string(field))
	if name == "" {
		return fmt.Errorf("metadata field name is required")
	}
	if strings.Contains(name, ".") {
		return fmt.Errorf("metadata field %q must be a top-level field", name)
	}
	if value == nil {
		return fmt.Errorf("metadata field %q value is required", name)
	}
	return nil
}

type ListJobsResponse struct {
	Jobs          []JobSummary
	NextPageToken string
}

// jobsListApi is embedded into Engine to avoid a new exported interface.
type jobsListApi interface {
	ListJobs(ctx context.Context, req ListJobsRequest) (ListJobsResponse, error)
}

type pageCursor struct {
	CreatedAt time.Time `json:"created_at"`
	TenantId  string    `json:"tenant_id"`
	JobID     string    `json:"job_id"`
}

func encodePageToken(cur pageCursor) (string, error) {
	raw, err := json.Marshal(cur)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

func decodePageToken(tok string) (pageCursor, error) {
	var cur pageCursor
	bytes, err := base64.RawURLEncoding.DecodeString(tok)
	if err != nil {
		return cur, fmt.Errorf("invalid page token")
	}
	if err := json.Unmarshal(bytes, &cur); err != nil {
		return cur, fmt.Errorf("invalid page token")
	}
	return cur, nil
}

// EncodeListJobsPageToken renders a cursor for clients consuming ListJobs.
func EncodeListJobsPageToken(createdAt time.Time, jobKey JobKey) (string, error) {
	return encodePageToken(pageCursor{CreatedAt: createdAt, TenantId: jobKey.TenantId, JobID: jobKey.JobId})
}

// DecodeListJobsPageToken parses a ListJobs page token into its cursor components.
func DecodeListJobsPageToken(tok string) (time.Time, JobKey, error) {
	cur, err := decodePageToken(tok)
	return cur.CreatedAt, JobKey{TenantId: cur.TenantId, JobId: cur.JobID}, err
}

func metadataPredicateSignature(predicates []MetadataPredicate) (string, error) {
	if len(predicates) == 0 {
		return "", nil
	}
	raw, err := json.Marshal(predicates)
	if err != nil {
		return "", fmt.Errorf("metadata predicates must be JSON-serializable: %w", err)
	}
	return string(raw), nil
}
