package runtimecore

import (
	"context"
	"errors"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/configurationbroker"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/internal/configstate"
)

func (r *Runtime) GetConfiguration(ctx context.Context, req jobdb.GetConfigurationRequest) (jobdb.ConfigurationSnapshot, error) {
	access, err := configurationbroker.FromRequest(ctx, req)
	if err != nil {
		return jobdb.ConfigurationSnapshot{}, err
	}
	return r.getConfiguration(ctx, access)
}

func (l *executionLease) GetConfiguration(ctx context.Context) (jobdb.ConfigurationSnapshot, error) {
	return l.runtime.getConfiguration(ctx, configurationbroker.Access{JobKey: l.snapshot.Identity.JobKey, LeaseID: l.snapshot.Identity.LeaseID, WorkerID: l.snapshot.Identity.WorkerID, TokenExpiry: l.LeaseExpiry()})
}

func (r *Runtime) getConfiguration(ctx context.Context, access configurationbroker.Access) (jobdb.ConfigurationSnapshot, error) {
	if access.JobKey.Validate() != nil || access.LeaseID == "" || access.WorkerID == "" {
		return jobdb.ConfigurationSnapshot{}, jobdb.ErrExecutionLeaseLost
	}
	limits := r.ConfigurationLimits()
	ctx, cancel := access.ReadContext(ctx, limits.ReadTimeout)
	defer cancel()
	if err := r.configurationBudgetError(ctx, access.TokenExpiry); err != nil {
		return jobdb.ConfigurationSnapshot{}, err
	}

	identity := LeaseIdentity{JobKey: access.JobKey, LeaseID: access.LeaseID, WorkerID: access.WorkerID}
	row, expiry, err := r.validateConfigurationLease(ctx, identity)
	if r.configurationLeaseExpired(access.TokenExpiry) {
		return jobdb.ConfigurationSnapshot{}, jobdb.ErrExecutionLeaseLost
	}
	if err != nil {
		return jobdb.ConfigurationSnapshot{}, configuration.SafeError(err)
	}
	readCtx, cancelRead := context.WithDeadline(ctx, expiry)
	defer cancelRead()
	if err := r.configurationBudgetError(readCtx, access.TokenExpiry, expiry); err != nil {
		return jobdb.ConfigurationSnapshot{}, err
	}

	result, readErr := r.GetTenantConfiguration(readCtx, row.JobKey.TenantId)
	if err := r.configurationBudgetError(readCtx, access.TokenExpiry, expiry); err != nil {
		return jobdb.ConfigurationSnapshot{}, err
	}
	if readErr == nil && r.cellConfigurations != nil && row.Cell.CellID != "" {
		key := jobdb.CellKey{TenantID: row.JobKey.TenantId, CellID: row.Cell.CellID}
		local, err := r.cellConfigurations.ReadCellConfiguration(readCtx, key)
		if budgetErr := r.configurationBudgetError(readCtx, access.TokenExpiry, expiry); budgetErr != nil {
			return jobdb.ConfigurationSnapshot{}, budgetErr
		}
		readErr = err
		if readErr == nil && len(local.Values) != 0 {
			if configuration.ValidateRevision(local.Revision) {
				result, readErr = configstate.Effective(result, local, limits)
			} else {
				readErr = jobdb.ErrConfigurationFailed
			}
		}
	}

	if err := r.configurationBudgetError(readCtx, access.TokenExpiry, expiry); err != nil {
		return jobdb.ConfigurationSnapshot{}, err
	}
	_, currentExpiry, leaseErr := r.validateConfigurationLease(readCtx, identity)
	if errors.Is(leaseErr, jobdb.ErrExecutionLeaseLost) {
		return jobdb.ConfigurationSnapshot{}, jobdb.ErrExecutionLeaseLost
	}
	if leaseErr == nil && currentExpiry.Before(expiry) {
		expiry = currentExpiry
	}
	if err := r.configurationBudgetError(readCtx, access.TokenExpiry, expiry); err != nil {
		return jobdb.ConfigurationSnapshot{}, err
	}
	if leaseErr != nil {
		return jobdb.ConfigurationSnapshot{}, configuration.SafeError(leaseErr)
	}
	if readErr != nil {
		return jobdb.ConfigurationSnapshot{}, configuration.SafeError(readErr)
	}
	return result, nil
}

func (r *Runtime) configurationLeaseExpired(expiry time.Time) bool {
	return !expiry.After(r.now()) || !expiry.After(time.Now())
}

func (r *Runtime) configurationBudgetError(ctx context.Context, expiries ...time.Time) error {
	for _, expiry := range expiries {
		if r.configurationLeaseExpired(expiry) {
			return jobdb.ErrExecutionLeaseLost
		}
	}
	if err := ctx.Err(); err != nil {
		return configuration.SafeError(err)
	}
	if deadline, ok := ctx.Deadline(); ok && !deadline.After(time.Now()) {
		return jobdb.ErrConfigurationUnavailable
	}
	return nil
}

func (r *Runtime) validateConfigurationLease(ctx context.Context, identity LeaseIdentity) (StoredJob, time.Time, error) {
	row, err := r.scheduler.GetJob(ctx, identity.JobKey)
	if errors.Is(err, jobdb.ErrJobNotFound) {
		err = jobdb.ErrExecutionLeaseLost
	}
	if err != nil {
		return StoredJob{}, time.Time{}, err
	}
	if row.JobKey != identity.JobKey || row.CancelRequested || row.Store == jobdb.JobStoreArchived {
		return StoredJob{}, time.Time{}, jobdb.ErrExecutionLeaseLost
	}
	lease, err := r.scheduler.ValidateLease(ctx, identity)
	if errors.Is(err, jobdb.ErrJobNotFound) {
		err = jobdb.ErrExecutionLeaseLost
	}
	if err != nil {
		return StoredJob{}, time.Time{}, err
	}
	live := lease.Identity
	if live.JobKey != identity.JobKey || live.LeaseID != identity.LeaseID || live.WorkerID != identity.WorkerID || r.configurationLeaseExpired(live.ExpiresAt) {
		return StoredJob{}, time.Time{}, jobdb.ErrExecutionLeaseLost
	}
	return row, live.ExpiresAt, nil
}
