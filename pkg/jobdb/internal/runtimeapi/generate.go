package runtimeapi

// Projects and cell secret administration are routed separately from generated
// runtime handlers so their authorization checks precede envelope decoding.
//go:generate go run github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen@v2.5.0 -package runtimeapi -exclude-tags projects,cell-secret-administration -generate types,client,chi-server,strict-server -response-type-suffix HTTPResponse -o zz_generated.go ../../../../openapi/jobdb-runtime.yaml

//go:generate go run ./genconsumer
