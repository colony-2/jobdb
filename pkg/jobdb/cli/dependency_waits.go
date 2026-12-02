package cli

import (
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	"github.com/spf13/cobra"
)

func newDependencyWaitsCmd() *cobra.Command {
	var project, baseURL string
	root := &cobra.Command{Use: "dependency-waits", Short: "Inspect exact-job dependency waits", Args: cobra.NoArgs}
	addProjectSelector(root, &project, true)
	root.PersistentFlags().StringVarP(&baseURL, "url", "u", "http://127.0.0.1:9047", "runtime server URL")
	client := func() (*remote.Runtime, error) {
		if strings.TrimSpace(project) == "" {
			return nil, fmt.Errorf("--project is required")
		}
		return exactReadClient(baseURL)
	}
	get := &cobra.Command{Use: "get JOB_ID WAIT_ID", Short: "Read a wait by exact consumer and wait ID", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, args []string) error {
		runtime, err := client()
		if err != nil {
			return err
		}
		wait, err := runtime.GetDependencyWait(cmd.Context(), jobdb.DependencyWaitKey{JobKey: jobdb.JobKey{TenantId: project, JobId: args[0]}, WaitID: args[1]})
		if err != nil {
			return err
		}
		return encodeProjectCLI(cmd.OutOrStdout(), wait)
	}}
	var request jobdb.ListDependencyWaitsRequest
	var states []string
	var target string
	list := &cobra.Command{Use: "list", Short: "Read consumer history or pending exact-target waits", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		runtime, err := client()
		if err != nil {
			return err
		}
		query := request
		query.TenantId = project
		if target != "" {
			query.Target = &jobdb.DependencyTarget{JobID: target}
		}
		for _, state := range states {
			query.States = append(query.States, jobdb.DependencyState(state))
		}
		waits, err := runtime.ListDependencyWaits(cmd.Context(), query)
		if err != nil {
			return err
		}
		return encodeProjectCLI(cmd.OutOrStdout(), waits)
	}}
	list.Flags().StringVar(&request.ConsumerJobID, "consumer-job", "", "consumer job ID (includes retained history)")
	list.Flags().StringVar(&target, "target-job", "", "job whose unresolved consumers to list")
	list.Flags().StringSliceVar(&states, "state", nil, "wait states; reverse lookup supports PENDING only")
	list.Flags().IntVar(&request.PageSize, "page-size", 100, "maximum waits per page")
	list.Flags().StringVar(&request.PageToken, "page-token", "", "continuation token")
	root.AddCommand(get, list)
	return root
}

func exactReadClient(baseURL string) (*remote.Runtime, error) {
	base, err := url.Parse(baseURL)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Host == "" || base.User != nil || base.RawQuery != "" || base.Fragment != "" {
		return nil, fmt.Errorf("--url must be an HTTP(S) server URL without credentials, query, or fragment")
	}
	return remote.NewProjectRuntime(strings.TrimRight(base.String(), "/"), &http.Client{Transport: configurationAuthTransport{token: os.Getenv("JOBDB_BEARER_TOKEN")}})
}
