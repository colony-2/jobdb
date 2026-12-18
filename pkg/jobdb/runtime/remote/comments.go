package remote

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/colony-2/jobdb/pkg/internal/commentinvocation"
	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/runtimeapi"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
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

func commentPath(read jobdb.CommentReadV2) string {
	path := "/v2/tenants/" + url.PathEscape(read.JobKey.TenantId) + "/jobs/" + url.PathEscape(read.JobKey.JobId)
	if read.Task != nil {
		path += "/leases/" + url.PathEscape(read.Task.LeaseID)
	}
	return path + "/comments"
}

func (r *Runtime) commentRequest(ctx context.Context, method string, read jobdb.CommentReadV2, suffix string, body, result any) (*http.Response, error) {
	var sentAt time.Time
	if method == http.MethodPatch && suffix == "/invocation" {
		sentAt = time.Now()
	}
	return r.commentRequestAt(ctx, method, read, commentPath(read)+suffix, body, result, sentAt)
}

func (r *Runtime) commentRequestAt(ctx context.Context, method string, read jobdb.CommentReadV2, path string, body, result any, sentAt time.Time) (*http.Response, error) {
	if read.JobKey.Validate() != nil {
		return nil, jobdb.ErrInvalidComment
	}
	if read.Task != nil && (read.Task.JobKey != read.JobKey || read.Task.LeaseID == "" || read.Task.LeaseToken == "") {
		return nil, jobdb.ErrExecutionLeaseLost
	}
	var data []byte
	if body != nil {
		var err error
		data, err = json.Marshal(body)
		if err != nil {
			return nil, err
		}
	}
	request, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(r.raw.Server, "/")+path, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if read.Task != nil {
		request.Header.Set("X-JobDB-Lease-Token", read.Task.LeaseToken)
		if id := commentinvocation.ID(ctx); id != "" && !isDelegationToken(read.Task.LeaseToken) {
			request.Header.Set(commentInvocationHeader, id)
		}
		if !sentAt.IsZero() {
			request.Header.Set(commentInvocationSentAtHeader, strconv.FormatInt(sentAt.UnixNano(), 10))
		}
	}
	response, err := r.delegations.restricted.Do(request)
	if err != nil {
		return nil, err
	}
	if response.StatusCode != 200 {
		defer response.Body.Close()
		var responseErr commentError
		_ = json.NewDecoder(io.LimitReader(response.Body, 4096)).Decode(&responseErr)
		for _, item := range commentErrors {
			if item.status == response.StatusCode && item.code == responseErr.Code {
				return nil, item.err
			}
		}
		if responseErr.Code == "invalid_delegation_credential" {
			return nil, jobdb.ErrExecutionLeaseLost
		}
		if responseErr.Code == "delegation_deadline_reached" {
			return nil, jobdb.ErrLeasePermissionDenied
		}
		return nil, fmt.Errorf("JobDB comment HTTP %d: %s", response.StatusCode, responseErr.Code)
	}
	if result != nil {
		defer response.Body.Close()
		if err := json.NewDecoder(response.Body).Decode(result); err != nil {
			return nil, err
		}
	}
	return response, nil
}

func (r *Runtime) PostCommentV2(ctx context.Context, request jobdb.PostCommentV2Request) (result jobdb.CommentV2, err error) {
	body := commentPost{Anchor: &request.Anchor, RetryKey: request.RetryKey, Payload: request.Payload, Audience: request.Audience}
	if len(request.ArtifactUploads) > runtimecore.MaxCommentArtifacts {
		return result, jobdb.ErrInvalidComment
	}
	var total int64
	for _, upload := range request.ArtifactUploads {
		if upload.Open == nil || upload.Size < 0 || upload.Size > runtimecore.MaxCommentArtifactBytes-total {
			return result, jobdb.ErrInvalidComment
		}
		reader, err := upload.Open()
		if err != nil {
			return result, err
		}
		if reader == nil {
			return result, jobdb.ErrInvalidComment
		}
		data, err := io.ReadAll(io.LimitReader(reader, upload.Size+1))
		closeErr := reader.Close()
		if err != nil || closeErr != nil || int64(len(data)) != upload.Size {
			return result, jobdb.ErrInvalidComment
		}
		total += upload.Size
		body.Attachments = append(body.Attachments, commentUpload{Name: upload.Name, Data: data})
	}
	_, err = r.commentRequest(ctx, http.MethodPost, jobdb.CommentReadV2{JobKey: request.JobKey}, "", body, &result)
	return
}

func commentQuery(after int64, limit int, through *int64) url.Values {
	query := url.Values{"after": {strconv.FormatInt(after, 10)}, "limit": {strconv.Itoa(limit)}}
	if through != nil {
		query.Set("through", strconv.FormatInt(*through, 10))
	}
	return query
}

func (r *Runtime) ListCommentsV2(ctx context.Context, request jobdb.ListCommentsV2Request) (result jobdb.CommentPageV2, err error) {
	_, err = r.commentRequest(ctx, http.MethodGet, request.CommentReadV2, "?"+commentQuery(request.After, request.Limit, request.Through).Encode(), nil, &result)
	return
}

func (r *Runtime) CommentStartupV2(ctx context.Context, task jobdb.CommentTaskAccess) (result jobdb.CommentStartupV2, err error) {
	_, err = r.commentRequest(ctx, http.MethodGet, jobdb.CommentReadV2{JobKey: task.JobKey, Task: &task}, "/startup", nil, &result)
	return
}

func (r *Runtime) ListStartupCommentsV2(ctx context.Context, task jobdb.CommentTaskAccess, snapshot jobdb.CommentStartupV2, after int64, limit int) (result jobdb.CommentPageV2, err error) {
	query := commentQuery(after, limit, &snapshot.Through)
	if snapshot.LastResultOrdinal != nil {
		query.Set("lastResultOrdinal", strconv.FormatInt(*snapshot.LastResultOrdinal, 10))
	}
	_, err = r.commentRequest(ctx, http.MethodGet, jobdb.CommentReadV2{JobKey: task.JobKey, Task: &task}, "/startup/comments?"+query.Encode(), nil, &result)
	return
}

func (r *Runtime) GetCommentV2(ctx context.Context, request jobdb.GetCommentV2Request) (result jobdb.CommentV2, err error) {
	if request.ID == "" {
		return result, jobdb.ErrCommentNotFound
	}
	_, err = r.commentRequest(ctx, http.MethodGet, request.CommentReadV2, "/"+url.PathEscape(request.ID), nil, &result)
	return
}

func (r *Runtime) OpenCommentArtifactV2(ctx context.Context, request jobdb.OpenCommentArtifactV2Request) (jobdb.ArtifactReader, error) {
	response, err := r.commentRequest(ctx, http.MethodGet, request.CommentReadV2, "/"+url.PathEscape(request.ID)+"/artifacts/"+url.PathEscape(request.Name), nil, nil)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, runtimecore.MaxCommentArtifactBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > runtimecore.MaxCommentArtifactBytes || response.ContentLength >= 0 && response.ContentLength != int64(len(data)) {
		return nil, fmt.Errorf("invalid JobDB comment attachment size")
	}
	return (runtimecore.CommentFile{Descriptor: jobdb.StoredArtifact{Name: request.Name, Size: int64(len(data))}, Data: data}).Reader(), nil
}

var _ jobdb.CommentsV2 = (*Runtime)(nil)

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

func (r *Runtime) ListMixedChaptersV2(ctx context.Context, request jobdb.ListMixedChaptersV2Request) (jobdb.MixedChapterPageV2, error) {
	query := url.Values{"startOrdinal": {strconv.FormatInt(request.StartOrdinal, 10)}, "limit": {strconv.Itoa(request.Limit)}}
	if request.After != nil {
		query.Set("afterOrdinal", strconv.FormatInt(request.After.Ordinal, 10))
		query.Set("afterPosition", strconv.FormatInt(request.After.Position, 10))
	}
	if request.Snapshot != nil {
		query.Set("throughOrdinal", strconv.FormatInt(request.Snapshot.ThroughOrdinal, 10))
		query.Set("throughSequence", strconv.FormatInt(request.Snapshot.ThroughSequence, 10))
	}
	var wire mixedCommentPage
	read := jobdb.CommentReadV2{JobKey: request.JobKey}
	path := strings.TrimSuffix(commentPath(read), "/comments") + "/chapters?" + query.Encode()
	if _, err := r.commentRequestAt(ctx, http.MethodGet, read, path, nil, &wire, time.Time{}); err != nil {
		return jobdb.MixedChapterPageV2{}, err
	}
	result := jobdb.MixedChapterPageV2{Snapshot: wire.Snapshot, Next: wire.Next, Items: make([]jobdb.MixedChapterV2, 0, len(wire.Items))}
	for _, item := range wire.Items {
		entry := jobdb.MixedChapterV2{ChapterPositionV2: item.ChapterPositionV2, Interlude: item.Interlude}
		switch {
		case item.Kind == "numbered" && item.Chapter != nil && item.Interlude == nil && item.Position == 0 && item.Ordinal == item.Chapter.Ordinal:
			chapter, err := fromAPIStoredChapter(*item.Chapter)
			if err != nil {
				return jobdb.MixedChapterPageV2{}, err
			}
			entry.Chapter = &chapter
		case item.Kind == "interlude" && item.Chapter == nil && item.Interlude != nil && item.Ordinal == item.Interlude.Anchor && item.Position > 0 && item.Position == item.Interlude.Sequence:
		default:
			return jobdb.MixedChapterPageV2{}, fmt.Errorf("invalid JobDB mixed chapter")
		}
		result.Items = append(result.Items, entry)
	}
	return result, nil
}
