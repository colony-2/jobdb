package remote

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/runtimeapi"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/exactinput"
)

type requestBodyKey struct{}

// Reject unknown API fields without decoding client JSON into interface values.
func strictRequestFields(next runtimeapi.StrictHandlerFunc, _ string) runtimeapi.StrictHandlerFunc {
	return func(ctx context.Context, w http.ResponseWriter, r *http.Request, request interface{}) (interface{}, error) {
		raw, _ := ctx.Value(requestBodyKey{}).([]byte)
		if edit, _ := metadataEditPath(r); edit && !json.Valid(raw) {
			return nil, jobdb.ErrInvalidJobMetadata
		}
		if _, appendForJob := request.(runtimeapi.AddChapterForJobRequestObject); appendForJob && !json.Valid(raw) {
			return nil, badRequest("chapter append requires a single JSON object")
		}
		if strings.HasSuffix(r.URL.Path, "/resource-backoff") {
			if err := validateResourceJSON(raw); err != nil {
				return nil, badRequest(err.Error())
			}
		}
		v := reflect.ValueOf(request)
		if v.Kind() == reflect.Struct {
			body := v.FieldByName("Body")
			if body.IsValid() && len(raw) > 0 {
				if err := validateRequestFields(raw, body.Type(), ""); err != nil {
					if isLeaseEventsPath(r.URL.EscapedPath()) {
						return nil, jobdb.ErrInvalidLeaseEventRequest
					}
					if isCellPath(r.URL.EscapedPath()) {
						return nil, jobdb.ErrInvalidCell
					}
					return nil, badRequest(err.Error())
				}
			}
			if body.IsValid() {
				if err := validateExactRequest(body.Interface()); err != nil {
					return nil, err
				}
			}
		}
		return next(ctx, w, r, request)
	}
}

func validateExactRequest(body any) error {
	switch body := body.(type) {
	case *runtimeapi.SubmitJobRequest:
		if body != nil {
			return exactinput.Submit(jobdb.SubmitJob{GoalID: stringValue(body.Job.GoalId), Dependencies: dependenciesFromAPI(body.Job.Dependencies)})
		}
	case *runtimeapi.SubmitRestartJobRequest:
		if body != nil {
			return exactinput.Restart(jobdb.SubmitRestartJob{ShareGoal: boolValue(body.Job.ShareGoal), Dependencies: dependenciesFromAPI(body.Job.Dependencies)})
		}
	case *runtimeapi.ListJobsRequest:
		if body != nil && len(cloneStringSlice(body.GoalIds)) != 0 {
			return jobdb.ErrJobGoalSemanticsUnsupported
		}
	case *runtimeapi.RescheduleExecutionRequest:
		if body != nil && body.DependencyWait != nil {
			return jobdb.ValidateDependencies(body.DependencyWait.Dependencies)
		}
	}
	return nil
}

func validateRequestFields(raw []byte, t reflect.Type, path string) error {
	if path == "clientPayloadUpdate" || strings.HasSuffix(path, ".clientPayloadUpdate") {
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return fmt.Errorf("%s cannot be null", path)
		}
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	// Raw messages, custom unions, application objects and scalar codecs stay opaque.
	if t.Kind() == reflect.Slice && t.Elem().Kind() != reflect.Uint8 {
		var values []json.RawMessage
		if json.Unmarshal(raw, &values) != nil {
			return nil
		}
		for _, v := range values {
			if err := validateRequestFields(v, t.Elem(), path+"[]"); err != nil {
				return err
			}
		}
	}
	if t.Kind() != reflect.Struct {
		return nil
	}
	fields := map[string]reflect.Type{}
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		tag := strings.Split(f.Tag.Get("json"), ",")[0]
		if tag != "" && tag != "-" {
			fields[tag] = f.Type
		}
	}
	if len(fields) == 0 {
		return nil
	}
	var values map[string]json.RawMessage
	if json.Unmarshal(raw, &values) != nil {
		return nil
	}
	for name, v := range values {
		if name == "kind" && t == reflect.TypeFor[runtimeapi.AddChapterRequest]() && bytes.Equal(bytes.TrimSpace(v), []byte("null")) {
			return fmt.Errorf("append kind must be omitted or a chapter kind")
		}
		ft, ok := fields[name]
		if !ok {
			return fmt.Errorf("unknown field %s%s", path+".", name)
		}
		child := name
		if path != "" {
			child = path + "." + name
		}
		if err := validateRequestFields(v, ft, child); err != nil {
			return err
		}
	}
	return nil
}
