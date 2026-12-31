package remote

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/stretchr/testify/require"
)

const commentProcessDB = "JOBDB_TEST_COMMENTS_PROCESS_DB"
const commentProcessRole = "JOBDB_TEST_COMMENTS_PROCESS_ROLE"
const commentWorkerProxy = "JOBDB_TEST_COMMENTS_WORKER_PROXY"

func TestCommentReplicaProcessHelper(t *testing.T) {
	database := os.Getenv(commentProcessDB)
	if database == "" {
		return
	}
	ctx := celltest.Context(context.Background())
	backend, err := sqlite.NewFromConfig(ctx, sqlite.Config{DBPath: database, Projects: celltest.UnrestrictedProjects{}})
	require.NoError(t, err)
	opts := ServerOptions{LeaseTokenSigningKey: bytes.Repeat([]byte{0x87}, 32), LeaseTokenAudience: "comments-replica-test"}
	var handler http.Handler
	if os.Getenv(commentProcessRole) == "isolated" {
		handler, err = NewDelegationServerWithOptions(backend, opts)
	} else {
		handler, err = NewServerWithOptions(backend, opts)
	}
	require.NoError(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, json.NewEncoder(os.Stdout).Encode("http://"+listener.Addr().String()))
	require.NoError(t, http.Serve(listener, celltest.Handler(handler)))
}
