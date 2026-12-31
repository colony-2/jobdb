package remote

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
)

type resourceLostReply struct {
	base   http.RoundTripper
	mu     sync.Mutex
	bodies [][]byte
}

func (r *resourceLostReply) RoundTrip(q *http.Request) (*http.Response, error) {
	if !strings.HasSuffix(q.URL.Path, "/resource-backoff") {
		return r.base.RoundTrip(q)
	}
	raw, err := io.ReadAll(q.Body)
	if err != nil {
		return nil, err
	}
	q.Body = io.NopCloser(bytes.NewReader(raw))
	r.mu.Lock()
	r.bodies = append(r.bodies, raw)
	first := len(r.bodies) == 1
	r.mu.Unlock()
	response, err := r.base.RoundTrip(q)
	if err == nil && first {
		_, _ = io.Copy(io.Discard, response.Body)
		response.Body.Close()
		return nil, errors.New("lost post-commit response")
	}
	return response, err
}
