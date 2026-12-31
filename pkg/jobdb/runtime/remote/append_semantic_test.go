package remote

import (
	"context"
	"errors"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

type semanticAppendProbe struct {
	*groupedDispatchProbe
	failure                     error
	ordinary, leased, submitted int
}

func (p *semanticAppendProbe) StartOrAppendJob(context.Context, jobdb.StartOrAppendJobRequest) (jobdb.JobHandle, error) {
	p.ordinary++
	return jobdb.JobHandle{}, p.failure
}
func (p *semanticAppendProbe) StartOrAppendJobWithLeaseByID(context.Context, jobdb.JobKey, string, string, jobdb.StartOrAppendJobRequest) (jobdb.JobHandle, error) {
	p.leased++
	return jobdb.JobHandle{}, p.failure
}
func (p *semanticAppendProbe) SubmitJob(context.Context, jobdb.SubmitJobRequest) (jobdb.JobHandle, error) {
	p.submitted++
	return jobdb.JobHandle{}, errors.New("unexpected fallback submission")
}

type lostAppendBody struct{ cause error }

func (b lostAppendBody) Read([]byte) (int, error) { return 0, b.cause }
func (b lostAppendBody) Close() error             { return nil }
