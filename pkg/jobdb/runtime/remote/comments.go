package remote

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/runtimeapi"
)

const commentHTTPBodyLimit = 64 << 20

type commentUpload struct {
	Name string `json:"name"`
	Data []byte `json:"dataBase64"`
}

type commentPost struct {
	Anchor      *int64                `json:"anchor"`
	RetryKey    string                `json:"retryKey"`
	Payload     []byte                `json:"payloadBase64"`
	Audience    jobdb.CommentAudience `json:"audience,omitempty"`
	Attachments []commentUpload       `json:"attachments,omitempty"`
}

type commentError struct {
	Code string `json:"code"`
}

type mixedCommentChapter struct {
	jobdb.ChapterPositionV2
	Kind      string                    `json:"kind"`
	Chapter   *runtimeapi.ChapterRecord `json:"chapter,omitempty"`
	Interlude *jobdb.CommentV2          `json:"interlude,omitempty"`
}

type mixedCommentPage struct {
	Snapshot jobdb.MixedChapterSnapshotV2 `json:"snapshot"`
	Items    []mixedCommentChapter        `json:"items"`
	Next     *jobdb.ChapterPositionV2     `json:"next,omitempty"`
}

var commentErrors = []struct {
	err    error
	status int
	code   string
}{
	{jobdb.ErrCommentsUnsupported, 501, "comments_unsupported"},
	{jobdb.ErrInvalidComment, 400, "invalid_comment"},
	{jobdb.ErrCommentNotReady, 409, "comment_not_ready"},
	{jobdb.ErrCommentStaleAnchor, 409, "comment_stale_anchor"},
	{jobdb.ErrCommentJobTerminal, 409, "comment_job_terminal"},
	{jobdb.ErrCommentRetryConflict, 409, "comment_retry_conflict"},
	{jobdb.ErrCommentNotFound, 404, "comment_not_found"},
	{jobdb.ErrJobNotFound, 404, "job_not_found"},
	{jobdb.ErrExecutionLeaseLost, 409, "execution_lease_lost"},
	{jobdb.ErrLeasePermissionDenied, 403, "lease_permission_denied"},
	{jobdb.ErrCellForbidden, 403, "comment_forbidden"},
	{jobdb.ErrProjectUnavailable, 403, "project_unavailable"},
	{jobdb.ErrProjectAccessDenied, 403, "project_access_denied"},
}

func writeCommentJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}

func writeCommentError(writer http.ResponseWriter, err error) {
	if writeDelegationError(writer, err) {
		return
	}
	for _, item := range commentErrors {
		if errors.Is(err, item.err) {
			writeCommentJSON(writer, item.status, commentError{item.code})
			return
		}
	}
	writeCommentJSON(writer, 500, commentError{"comment_unavailable"})
}

func (s *proxyServer) serveComments(writer http.ResponseWriter, request *http.Request) bool {
	parts := strings.Split(request.URL.EscapedPath(), "/")
	if len(parts) < 7 || parts[1] != "v2" || (parts[2] != "tenants" && parts[2] != "projects") || parts[4] != "jobs" {
		return false
	}
	suffix := parts[6:]
	taskRoute := len(suffix) >= 3 && suffix[0] == "leases" && suffix[2] == "comments"
	mixedRoute := len(suffix) == 1 && suffix[0] == "chapters"
	if suffix[0] != "comments" && !taskRoute && !mixedRoute {
		return false
	}
	writer.Header().Set("Cache-Control", "no-store")
	fail := func(err error) bool { writeCommentError(writer, err); return true }
	tenant, tenantErr := url.PathUnescape(parts[3])
	job, jobErr := url.PathUnescape(parts[5])
	key := jobdb.JobKey{TenantId: tenant, JobId: job}
	if tenantErr != nil || jobErr != nil || key.Validate() != nil {
		return fail(jobdb.ErrInvalidComment)
	}
	ctx := request.Context()
	read := jobdb.CommentReadV2{JobKey: key}
	if taskRoute {
		leaseID, err := url.PathUnescape(suffix[1])
		if err != nil || leaseID == "" || len(request.Header.Values("X-JobDB-Lease-Token")) != 1 {
			return fail(jobdb.ErrLeasePermissionDenied)
		}
		token := request.Header.Get("X-JobDB-Lease-Token")
		invocationRoute := len(suffix) == 4 && suffix[3] == "invocation" && request.Method != http.MethodGet
		if !invocationRoute && request.Method != http.MethodGet {
			return fail(jobdb.ErrLeasePermissionDenied)
		}
		var workerID string
		if isDelegationToken(token) {
			if invocationRoute {
				return fail(jobdb.ErrLeasePermissionDenied)
			}
			claims, _, err := s.checkedDelegation(ctx, token, key, leaseID)
			if err != nil {
				return fail(err)
			}
			if !claims.Grant.Permissions.ReadComments {
				return fail(jobdb.ErrLeasePermissionDenied)
			}
			if err := s.checkCommentInvocation(ctx, claims.Parent, claims.CommentInvocation); err != nil {
				return fail(err)
			}
			workerID = claims.Parent.WorkerID
		} else {
			if invocationRoute && request.Method == http.MethodDelete {
				claims, err := s.tokens.parse(token)
				if err != nil || claims.TenantID != key.TenantId || claims.JobID != key.JobId || claims.LeaseID != leaseID {
					return fail(jobdb.ErrExecutionLeaseLost)
				}
				s.serveCommentInvocation(writer, request, claims)
				return true
			}
			claims, err := s.validatedLeaseClaims(ctx, token, key, leaseID)
			if err != nil {
				return fail(err)
			}
			if invocationRoute {
				s.serveCommentInvocation(writer, request, claims)
				return true
			}
			if len(request.Header.Values(commentInvocationHeader)) != 1 {
				return fail(jobdb.ErrLeasePermissionDenied)
			}
			if err := s.checkCommentInvocation(ctx, claims, request.Header.Get(commentInvocationHeader)); err != nil {
				return fail(err)
			}
			workerID = claims.WorkerID
		}
		read.Task = &jobdb.CommentTaskAccess{JobKey: key, LeaseID: leaseID, WorkerID: workerID}
		suffix = suffix[2:]
	} else if hasCellSecretLeaseCredential(request) {
		return fail(jobdb.ErrLeasePermissionDenied)
	}
	api, ok := s.runtime.(jobdb.CommentsV2)
	if !ok {
		return fail(jobdb.ErrCommentsUnsupported)
	}
	if mixedRoute && request.Method == http.MethodGet {
		return s.serveMixedChapters(writer, request, api, key)
	}
	if len(suffix) == 1 && request.Method == http.MethodPost {
		var body commentPost
		decoder := json.NewDecoder(http.MaxBytesReader(writer, request.Body, commentHTTPBodyLimit))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&body); err != nil || decoder.Decode(new(any)) != io.EOF || body.Anchor == nil {
			return fail(jobdb.ErrInvalidComment)
		}
		post := jobdb.PostCommentV2Request{JobKey: key, Anchor: *body.Anchor, RetryKey: body.RetryKey, Payload: body.Payload, Audience: body.Audience}
		for _, file := range body.Attachments {
			post.ArtifactUploads = append(post.ArtifactUploads, jobdb.ArtifactUpload{Name: file.Name, Size: int64(len(file.Data)), Open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(file.Data)), nil }})
		}
		comment, err := api.PostCommentV2(ctx, post)
		if err != nil {
			return fail(err)
		}
		writeCommentJSON(writer, 200, comment)
		return true
	}
	if request.Method != http.MethodGet {
		writer.WriteHeader(405)
		return true
	}
	if len(suffix) == 1 || taskRoute && len(suffix) <= 3 && suffix[1] == "startup" {
		if len(suffix) == 2 {
			snapshot, err := api.CommentStartupV2(ctx, *read.Task)
			if err != nil {
				return fail(err)
			}
			writeCommentJSON(writer, 200, snapshot)
			return true
		}
		query, err := url.ParseQuery(request.URL.RawQuery)
		if err != nil {
			return fail(jobdb.ErrInvalidComment)
		}
		after, err := optionalCommentNumber(query, "after")
		if err != nil {
			return fail(err)
		}
		limit, err := optionalCommentNumber(query, "limit")
		if err != nil || limit != nil && *limit > 100 {
			return fail(jobdb.ErrInvalidComment)
		}
		through, err := optionalCommentNumber(query, "through")
		if err != nil {
			return fail(err)
		}
		var page jobdb.CommentPageV2
		if len(suffix) == 1 {
			page, err = api.ListCommentsV2(ctx, jobdb.ListCommentsV2Request{CommentReadV2: read, After: commentNumber(after), Through: through, Limit: int(commentNumber(limit))})
		} else {
			if suffix[2] != "comments" || through == nil {
				return fail(jobdb.ErrInvalidComment)
			}
			last, fieldErr := optionalCommentNumber(query, "lastResultOrdinal")
			if fieldErr != nil {
				return fail(fieldErr)
			}
			page, err = api.ListStartupCommentsV2(ctx, *read.Task, jobdb.CommentStartupV2{Through: *through, LastResultOrdinal: last}, commentNumber(after), int(commentNumber(limit)))
		}
		if err != nil {
			return fail(err)
		}
		writeCommentJSON(writer, 200, page)
		return true
	}
	if len(suffix) == 2 {
		id, err := url.PathUnescape(suffix[1])
		if err != nil {
			return fail(jobdb.ErrCommentNotFound)
		}
		comment, err := api.GetCommentV2(ctx, jobdb.GetCommentV2Request{CommentReadV2: read, ID: id})
		if err != nil {
			return fail(err)
		}
		writeCommentJSON(writer, 200, comment)
		return true
	}
	if len(suffix) == 4 && suffix[2] == "artifacts" {
		id, idErr := url.PathUnescape(suffix[1])
		name, nameErr := url.PathUnescape(suffix[3])
		if idErr != nil || nameErr != nil {
			return fail(jobdb.ErrCommentNotFound)
		}
		artifact, err := api.OpenCommentArtifactV2(ctx, jobdb.OpenCommentArtifactV2Request{GetCommentV2Request: jobdb.GetCommentV2Request{CommentReadV2: read, ID: id}, Name: name})
		if err != nil {
			return fail(err)
		}
		reader, err := artifact.Open()
		if err != nil {
			return fail(err)
		}
		defer reader.Close()
		writer.Header().Set("Content-Type", "application/octet-stream")
		writer.Header().Set("Content-Length", strconv.FormatInt(artifact.Size(), 10))
		_, _ = io.Copy(writer, reader)
		return true
	}
	return fail(jobdb.ErrCommentNotFound)
}

func optionalCommentNumber(query url.Values, field string) (*int64, error) {
	values := query[field]
	if len(values) == 0 {
		return nil, nil
	}
	value, err := strconv.ParseInt(values[0], 10, 64)
	if len(values) != 1 || err != nil || value < 0 {
		return nil, jobdb.ErrInvalidComment
	}
	return &value, nil
}

func commentNumber(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}

func (s *proxyServer) serveMixedChapters(writer http.ResponseWriter, request *http.Request, api jobdb.CommentsV2, key jobdb.JobKey) bool {
	fail := func(err error) bool { writeCommentError(writer, err); return true }
	query, err := url.ParseQuery(request.URL.RawQuery)
	if err != nil {
		return fail(jobdb.ErrInvalidComment)
	}
	start, err := optionalCommentNumber(query, "startOrdinal")
	if err != nil {
		return fail(err)
	}
	limit, err := optionalCommentNumber(query, "limit")
	if err != nil || limit != nil && *limit > 100 {
		return fail(jobdb.ErrInvalidComment)
	}
	ordinal, err := optionalCommentNumber(query, "afterOrdinal")
	if err != nil {
		return fail(err)
	}
	position, err := optionalCommentNumber(query, "afterPosition")
	if err != nil || (ordinal == nil) != (position == nil) {
		return fail(jobdb.ErrInvalidComment)
	}
	throughSequence, err := optionalCommentNumber(query, "throughSequence")
	if err != nil || (throughSequence != nil) != query.Has("throughOrdinal") {
		return fail(jobdb.ErrInvalidComment)
	}
	options := jobdb.ListMixedChaptersV2Request{JobKey: key, StartOrdinal: commentNumber(start), Limit: int(commentNumber(limit))}
	if ordinal != nil {
		options.After = &jobdb.ChapterPositionV2{Ordinal: *ordinal, Position: *position}
	}
	if throughSequence != nil {
		throughOrdinal, err := strconv.ParseInt(query.Get("throughOrdinal"), 10, 64)
		if err != nil || len(query["throughOrdinal"]) != 1 {
			return fail(jobdb.ErrInvalidComment)
		}
		options.Snapshot = &jobdb.MixedChapterSnapshotV2{ThroughOrdinal: throughOrdinal, ThroughSequence: *throughSequence}
	}
	page, err := api.ListMixedChaptersV2(request.Context(), options)
	if err != nil {
		return fail(err)
	}
	result := mixedCommentPage{Snapshot: page.Snapshot, Next: page.Next, Items: make([]mixedCommentChapter, 0, len(page.Items))}
	for _, item := range page.Items {
		wire := mixedCommentChapter{ChapterPositionV2: item.ChapterPositionV2, Kind: "interlude", Interlude: item.Interlude}
		if item.Chapter != nil {
			chapter, err := toAPIStoredChapter(request.Context(), *item.Chapter)
			if err != nil {
				return fail(err)
			}
			wire.Kind, wire.Chapter = "numbered", &chapter
		}
		result.Items = append(result.Items, wire)
	}
	writeCommentJSON(writer, 200, result)
	return true
}
