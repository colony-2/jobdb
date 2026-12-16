package toyimpl

import (
	"context"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/configurationbroker"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/internal/configstate"
)

var (
	_ jobdb.CellConfigurationAdmin = (*Runtime)(nil)
)

func configurationContext(ctx context.Context, duration time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithTimeout(ctx, duration)
}

func (r *Runtime) GetCellConfiguration(ctx context.Context, key jobdb.CellKey) (jobdb.ConfigurationSnapshot, error) {
	return r.cellConfiguration(ctx, key, jobdb.TenantConfigurationRead, configstate.CellChange{})
}

// GetNamedCellConfiguration reads the local or effective view by retained name.
func (r *Runtime) GetNamedCellConfiguration(ctx context.Context, tenant, name string, localOnly bool) (jobdb.ConfigurationSnapshot, error) {
	limits := r.ConfigurationLimits()
	ctx, cancel := configurationContext(ctx, limits.ReadTimeout)
	defer cancel()
	if err := configstate.AuthorizeNamedCellRead(ctx, tenant, name, r); err != nil {
		return jobdb.ConfigurationSnapshot{}, err
	}
	local, defaults, err := r.captureNamedCellConfiguration(ctx, tenant, name, localOnly)
	if err != nil {
		return jobdb.ConfigurationSnapshot{}, configuration.SafeError(err)
	}
	if localOnly {
		return local, configuration.ValidateSnapshot(local, limits)
	}
	if err := configuration.ValidateSnapshot(defaults, limits); err != nil {
		return jobdb.ConfigurationSnapshot{}, err
	}
	return configstate.Effective(defaults, local, limits)
}

func (r *Runtime) captureNamedCellConfiguration(ctx context.Context, tenant, name string, localOnly bool) (local, defaults jobdb.ConfigurationSnapshot, err error) {
	r.engine.mu.Lock()
	defer r.engine.mu.Unlock()
	if err = ctx.Err(); err != nil {
		return
	}
	cells := r.engine.cells[tenant]
	if cells == nil {
		return local, defaults, jobdb.ErrCellNotFound
	}
	cell, ok := cells.ByName(name)
	if !ok {
		return local, defaults, jobdb.ErrCellNotFound
	}
	local = configuration.Clone(r.engine.readCellConfigurationLocked(jobdb.CellKey{TenantID: tenant, CellID: cell.ID}))
	if localOnly {
		return local, defaults, nil
	}
	store, ok := r.Store.(*configuration.MemoryStore)
	if !ok || store == nil {
		return local, defaults, jobdb.ErrScopedConfigurationUnsupported
	}
	defaults, err = store.Read(ctx, tenant)
	return
}

func (r *Runtime) SetCellConfigurationValue(ctx context.Context, req jobdb.SetCellConfigurationValueRequest) (string, error) {
	snapshot, err := r.cellConfiguration(ctx, req.CellKey, jobdb.TenantConfigurationSet, configstate.CellChange{Name: req.Name, Value: req.Value, ExpectedRevision: req.ExpectedRevision})
	return snapshot.Revision, err
}

func (r *Runtime) RemoveCellConfigurationValue(ctx context.Context, req jobdb.RemoveCellConfigurationValueRequest) (string, error) {
	snapshot, err := r.cellConfiguration(ctx, req.CellKey, jobdb.TenantConfigurationRemove, configstate.CellChange{Name: req.Name, Remove: true, ExpectedRevision: req.ExpectedRevision})
	return snapshot.Revision, err
}

func (r *Runtime) cellConfiguration(ctx context.Context, key jobdb.CellKey, action jobdb.TenantConfigurationAction, change configstate.CellChange) (jobdb.ConfigurationSnapshot, error) {
	ctx, cancel := configurationContext(ctx, r.ConfigurationLimits().ReadTimeout)
	defer cancel()
	if err := configstate.AuthorizeCell(ctx, key, action, r.projects); err != nil {
		return jobdb.ConfigurationSnapshot{}, err
	}
	write := action != jobdb.TenantConfigurationRead
	if write {
		if err := configstate.ValidateChange(change, r.ConfigurationLimits()); err != nil {
			return jobdb.ConfigurationSnapshot{}, err
		}
	}
	r.engine.mu.Lock()
	defer r.engine.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return jobdb.ConfigurationSnapshot{}, configuration.SafeError(err)
	}
	cells := r.engine.cells[key.TenantID]
	if cells == nil {
		return jobdb.ConfigurationSnapshot{}, jobdb.ErrCellNotFound
	}
	if _, ok := cells.Cells[key.CellID]; !ok {
		return jobdb.ConfigurationSnapshot{}, jobdb.ErrCellNotFound
	}
	current := r.engine.readCellConfigurationLocked(key)
	if !write {
		if err := configuration.ValidateSnapshot(current, r.ConfigurationLimits()); err != nil {
			return jobdb.ConfigurationSnapshot{}, err
		}
		return configuration.Clone(current), nil
	}
	next, err := configstate.Apply(current, change, r.ConfigurationLimits())
	if err != nil {
		return jobdb.ConfigurationSnapshot{}, err
	}
	if next.Revision != current.Revision {
		if r.engine.cellConfiguration == nil {
			r.engine.cellConfiguration = make(map[jobdb.CellKey]jobdb.ConfigurationSnapshot)
		}
		r.engine.cellConfiguration[key] = next
	}
	return jobdb.ConfigurationSnapshot{Revision: next.Revision}, nil
}

func (engine *ToyEngine) readCellConfigurationLocked(key jobdb.CellKey) jobdb.ConfigurationSnapshot {
	if snapshot, ok := engine.cellConfiguration[key]; ok {
		return snapshot
	}
	return configstate.Empty("cell", key.TenantID, key.CellID)
}

func (r *Runtime) getConfiguration(ctx context.Context, access configurationbroker.Access) (jobdb.ConfigurationSnapshot, error) {
	ctx, cancel := access.ReadContext(ctx, r.ConfigurationLimits().ReadTimeout)
	defer cancel()
	var leaseExpiry time.Time
	if err := r.withConfigurationLease(access, func(record *jobRecord) error {
		leaseExpiry = record.leaseExpiresAt
		return nil
	}); err != nil {
		return jobdb.ConfigurationSnapshot{}, err
	}
	readCtx, cancelRead := context.WithDeadline(ctx, leaseExpiry)
	defer cancelRead()
	tenant, storeErr := r.GetTenantConfiguration(readCtx, access.JobKey.TenantId)
	var result jobdb.ConfigurationSnapshot
	err := r.withConfigurationLease(access, func(record *jobRecord) error {
		if storeErr != nil {
			return storeErr
		}
		if err := readCtx.Err(); err != nil {
			return err
		}
		var local jobdb.ConfigurationSnapshot
		if record.cell.CellID != "" {
			local = r.engine.readCellConfigurationLocked(jobdb.CellKey{TenantID: access.JobKey.TenantId, CellID: record.cell.CellID})
		}
		var err error
		result, err = configstate.Effective(tenant, local, r.ConfigurationLimits())
		return err
	})
	if deadlineErr := readCtx.Err(); deadlineErr != nil && err == nil {
		err = deadlineErr
	}
	now := r.now()
	if !access.TokenExpiry.After(now) || !leaseExpiry.After(now) {
		return jobdb.ConfigurationSnapshot{}, jobdb.ErrExecutionLeaseLost
	}
	if err != nil {
		return jobdb.ConfigurationSnapshot{}, configuration.SafeError(err)
	}
	return result, nil
}

func (r *Runtime) withConfigurationLease(access configurationbroker.Access, fn func(*jobRecord) error) error {
	r.engine.mu.Lock()
	defer r.engine.mu.Unlock()
	record := r.engine.jobRecords[access.JobKey]
	if record == nil {
		return jobdb.ErrExecutionLeaseLost
	}
	record.mu.Lock()
	defer record.mu.Unlock()
	now := r.now()
	if !access.TokenExpiry.After(now) {
		return jobdb.ErrExecutionLeaseLost
	}
	if err := verifyConfigurationLease(record, access.LeaseID, access.WorkerID, now); err != nil {
		return err
	}
	return fn(record)
}

func verifyConfigurationLease(record *jobRecord, leaseID, workerID string, now time.Time) error {
	if leaseID == "" || workerID == "" || record.leaseID != leaseID || record.leaseWorkerID != workerID || !record.leased || !record.leaseExpiresAt.After(now) || record.cancelled || record.archived != nil {
		return jobdb.ErrExecutionLeaseLost
	}
	return nil
}
