package main

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

func main() {
	info := jobdb.CurrentBuildInfo()
	if err := json.NewEncoder(os.Stdout).Encode(info); err != nil {
		panic(err)
	}
	expected := os.Getenv("JOBDB_FIXTURE_EXPECT_VERSION")
	valid := info.Path == "github.com/colony-2/jobdb" && expected != ""
	if expected == "candidate" {
		valid = valid && info.Replacement != nil && (info.Replacement.Version == "" || info.Replacement.Version == "(devel)")
	} else {
		valid = valid && info.Version == expected && info.Replacement == nil
	}
	if !valid {
		fmt.Fprintf(os.Stderr, "linked JobDB does not match %q\n", expected)
		os.Exit(1)
	}
}
