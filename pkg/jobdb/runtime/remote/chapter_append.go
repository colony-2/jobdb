package remote

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/runtimeapi"
)

func prepareJobChapterAppend(writer http.ResponseWriter, request *http.Request) bool {
	parts := strings.Split(request.URL.EscapedPath(), "/")
	if request.Method != http.MethodPost || len(parts) != 7 || parts[1] != "v1" || (parts[2] != "tenants" && parts[2] != "projects") || parts[4] != "jobs" || parts[6] != "add_chapter" {
		return true
	}
	writer.Header().Set("Cache-Control", "no-store")
	if hasCellSecretLeaseCredential(request) || len(request.Header.Values("X-JobDB-Comment-Invocation")) != 0 {
		writeCommentError(writer, jobdb.ErrLeasePermissionDenied)
		return false
	}
	if request.Body != nil {
		request.Body = http.MaxBytesReader(writer, request.Body, 64<<20)
	}
	return true
}

func (s *proxyServer) AddChapterForJob(ctx context.Context, request runtimeapi.AddChapterForJobRequestObject) (runtimeapi.AddChapterForJobResponseObject, error) {
	body := request.Body
	if body == nil || jobdb.ChapterKind(body.Kind) != jobdb.ChapterInterlude || body.Anchor == nil {
		return jobChapterAppendError(jobdb.ErrInvalidInterlude), nil
	}
	post := jobdb.AppendInterludeRequest{
		JobKey: jobdb.JobKey{TenantId: request.TenantId, JobId: request.JobId},
		Anchor: body.Anchor, RetryKey: body.RetryKey,
	}
	if body.Audience != nil {
		post.Audience = jobdb.InterludeAudience(*body.Audience)
	}
	if body.PayloadBase64 != nil {
		post.Payload = *body.PayloadBase64
	}
	if body.Attachments != nil {
		for _, file := range *body.Attachments {
			post.ArtifactUploads = append(post.ArtifactUploads, jobdb.ArtifactUpload{Name: file.Name, Size: int64(len(file.DataBase64)), Open: func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(file.DataBase64)), nil
			}})
		}
	}
	result, err := s.runtime.AppendChapter(ctx, jobdb.AppendChapterRequest{Kind: jobdb.ChapterInterlude, Interlude: &post})
	if err != nil || result.Interlude == nil {
		return jobChapterAppendError(err), nil
	}
	return runtimeapi.AddChapterForJob200JSONResponse(*result.Interlude), nil
}

func jobChapterAppendError(err error) runtimeapi.AddChapterForJobdefaultJSONResponse {
	for _, item := range commentErrors {
		if errors.Is(err, item.err) {
			return runtimeapi.AddChapterForJobdefaultJSONResponse{StatusCode: item.status, Body: runtimeapi.ErrorResponse{Code: runtimeapi.ErrorCode(item.code), Message: item.err.Error()}}
		}
	}
	return runtimeapi.AddChapterForJobdefaultJSONResponse{StatusCode: 500, Body: runtimeapi.ErrorResponse{Code: "comment_unavailable", Message: "chapter append unavailable"}}
}
