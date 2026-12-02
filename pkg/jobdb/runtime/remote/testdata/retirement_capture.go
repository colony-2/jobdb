package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
)

type capture struct {
	Method    string
	Path      string
	Body      json.RawMessage
	Committed jobdb.JobKey
}

type transportFunc func(*http.Request) (*http.Response, error)

func (transport transportFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return transport(request)
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	ctx := celltest.Context(context.Background())
	if len(os.Args) == 3 {
		backend, err := sqlite.NewFromConfig(ctx, sqlite.Config{Projects: celltest.UnrestrictedProjects{}, DBPath: os.Args[2]})
		switch os.Args[1] {
		case "refuse":
			if backend != nil {
				_ = backend.Close(ctx)
				panic("pinned runtime opened converted store")
			}
			if err == nil || err.Error() != "sqlite runtime: unsupported database format 16" {
				panic(fmt.Sprintf("pinned runtime failed for unexpected reason: %v", err))
			}
			fmt.Printf("pinned runtime refused converted store: %v\n", err)
		case "restore":
			check(err)
			defer func() { check(backend.Close(ctx)) }()
			page, err := backend.ListJobs(ctx, jobdb.ListJobsRequest{TenantIds: []string{"tenant"}})
			check(err)
			if len(page.Jobs) != 3 {
				panic(fmt.Sprintf("restored committed jobs: got %d, want 3", len(page.Jobs)))
			}
			fmt.Println("pinned runtime opened the restored backup and listed all three committed jobs")
		default:
			panic("unknown mode")
		}
		return
	}
	backend, err := sqlite.NewFromConfig(ctx, sqlite.Config{Projects: celltest.UnrestrictedProjects{}, DBPath: os.Args[1]})
	check(err)
	defer func() { check(backend.Close(ctx)) }()
	server := httptest.NewServer(celltest.Handler(remote.NewServer(backend)))
	defer server.Close()
	lost := errors.New("pinned HTTP response deliberately lost")
	var captures []capture
	client, err := remote.New(server.URL, &http.Client{Transport: transportFunc(func(request *http.Request) (*http.Response, error) {
		body, err := io.ReadAll(request.Body)
		check(err)
		check(request.Body.Close())
		request.Body = io.NopCloser(bytes.NewReader(body))
		response, err := server.Client().Transport.RoundTrip(request)
		check(err)
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			failure, err := io.ReadAll(response.Body)
			check(err)
			panic(fmt.Sprintf("pinned commit failed: HTTP %d %s", response.StatusCode, failure))
		}
		var handle jobdb.JobHandle
		check(json.NewDecoder(response.Body).Decode(&handle))
		captures = append(captures, capture{Method: request.Method, Path: request.URL.RequestURI(), Body: json.RawMessage(body), Committed: handle.JobKey})
		return nil, lost
	})})
	check(err)
	assertLost := func(handle jobdb.JobHandle, err error) jobdb.JobKey {
		if handle != (jobdb.JobHandle{}) || !errors.Is(err, lost) {
			panic(fmt.Sprintf("response was not lost: %+v %v", handle, err))
		}
		key := captures[len(captures)-1].Committed
		if err := key.Validate(); err != nil {
			panic(err)
		}
		_, err = backend.GetJob(ctx, key)
		check(err)
		fmt.Fprintf(os.Stderr, "dropped committed %s %s response; confirmed %s in pinned storage\n", captures[len(captures)-1].Method, captures[len(captures)-1].Path, key.JobId)
		return key
	}
	at := time.Date(2025, 1, 2, 3, 4, 5, 0, time.FixedZone("offset", 3600))
	var cell = jobdb.CreateCellRequest{TenantID: "tenant", Name: "work", Repo: "example.test/work"}
	_, err = backend.CreateCell(ctx, cell)
	check(err)
	source := assertLost(client.SubmitJob(ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", JobID: "ordinary-destination", Cell: cell.Name, CellRepo: cell.Repo, JobType: "work", AvailableAt: &at, Data: jobdb.NewTaskDataOrPanic("original", jobdb.NewArtifactFromBytes("retained.bin", []byte("old-response artifact\x00")))}}))
	explicit := assertLost(client.SubmitRestartJob(ctx, jobdb.SubmitRestartJobRequest{Job: jobdb.SubmitRestartJob{PriorJobKey: source, Cell: cell.Name, JobID: "restart-destination"}}))
	assertLost(client.SubmitRestartJob(ctx, jobdb.SubmitRestartJobRequest{RequestID: "retained-request", Job: jobdb.SubmitRestartJob{PriorJobKey: explicit, Cell: cell.Name}}))
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	check(encoder.Encode(captures))
}
