package remote

import (
	"net/http"
)

// Record status only: never retain secret response bodies or bearer tokens.
type leaseAuthorityResponse struct {
	http.ResponseWriter
	status int
}

func (w *leaseAuthorityResponse) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}
