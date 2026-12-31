package remote

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/runtimeapi"
)

func (r cellResponse) VisitListLeaseEventsResponse(w http.ResponseWriter) error { return r.write(w) }
func (s *proxyServer) ListLeaseEvents(ctx context.Context, q runtimeapi.ListLeaseEventsRequestObject) (runtimeapi.ListLeaseEventsResponseObject, error) {
	var req jobdb.ListLeaseEventsRequest
	raw, _ := ctx.Value(requestBodyKey{}).([]byte)
	if len(raw) == 0 || json.Unmarshal(raw, &req) != nil {
		return cellResponse{err: jobdb.ErrInvalidLeaseEventRequest}, nil
	}
	req.TenantID = q.TenantId
	req, err := jobdb.NormalizeLeaseEventRequest(req)
	if err != nil {
		return cellResponse{err: err}, nil
	}
	if err = jobdb.AuthorizeCell(ctx, req.TenantID, "", "jobs.list"); err != nil {
		return cellResponse{err: err}, nil
	}
	out, err := jobdb.ListLeaseEvents(ctx, s.runtime, req)
	return cellResponse{body: out, err: err}, nil
}
func isLeaseEventsPath(path string) bool {
	p := strings.Split(path, "/")
	return len(p) == 6 && p[1] == "v1" && p[2] == "tenants" && p[4] == "lease-events" && p[5] == "query"
}
