package runtimetest

import (
	"context"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
)

func PrimaryGoalContext(ctx context.Context) context.Context { return celltest.Context(ctx) }
