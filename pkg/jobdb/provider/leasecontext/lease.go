package leasecontext

import (
	"context"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/leaseauth"
)

type Claims = leaseauth.Claims

func ClaimsFromContext(ctx context.Context) (Claims, bool) {
	return leaseauth.ClaimsFromContext(ctx)
}

func Matches(claims Claims, key jobdb.JobKey, leaseID string) bool {
	return leaseauth.Matches(claims, key, leaseID)
}

func Authorize(ctx context.Context, key jobdb.JobKey, leaseID string) (bool, error) {
	return leaseauth.Authorize(ctx, key, leaseID)
}
