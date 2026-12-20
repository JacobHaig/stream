package schedule

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
)

// ErrBackfillRunning is returned when a pipeline already runs a backfill.
var ErrBackfillRunning = errors.New("schedule: the pipeline runs a backfill already")

// backfillPoll is how often a backfill looks at its value's update, and
// asks again for a pipeline that is busy. Tests lower it.
var backfillPoll = 25 * time.Millisecond

// BackfillStep prepares the update of one value of a backfill: the run's
// options and its definition (stream.Backfill). It is called when the
// value's turn comes, so the definition is built from the settings in
// effect then. RunOptions.Backfill is set for it.
type BackfillStep func(ctx context.Context, index int, value string) (RunOptions, func() (engine.Pipeline, error), error)

// backfillRun is a backfill that runs.
type backfillRun struct {
	backfillID int64
	cancel     context.CancelFunc
	canceled   bool // a person canceled it (with Service.mu held)
	done       chan struct{}
}

// StartBackfill runs the values of a backfill that have not completed, one
// at a time, each as a run of its own definition (RunWith with
// RunOptions.Backfill), in the order given. A value waits while the
// pipeline is busy. The backfill stops at the first value that fails.
//
// report is called with a copy of the backfill after every change of
// state, from the goroutine that runs it, so the caller can save it. When
// the service stops, the backfill ends as interrupted.
func (service *Service) StartBackfill(backfill observe.Backfill, step BackfillStep, report func(observe.Backfill)) error {
	service.mu.Lock()
	defer service.mu.Unlock()
	if _, err := service.get(backfill.Pipeline); err != nil {
		return err
	}
	if !service.running || service.stopped || service.runCtx == nil {
		return ErrStopped
	}
	if current := service.backfills[backfill.Pipeline]; current != nil {
		return fmt.Errorf("%w (backfill %d)", ErrBackfillRunning, current.backfillID)
	}
	ctx, cancel := context.WithCancel(service.runCtx)
	run := &backfillRun{backfillID: backfill.Number, cancel: cancel, done: make(chan struct{})}
	if service.backfills == nil {
		service.backfills = map[string]*backfillRun{}
	}
	service.backfills[backfill.Pipeline] = run
	backfill = backfill.Clone()
	backfill.State, backfill.Ended, backfill.Error = observe.BackfillRunning, nil, ""
	go service.runBackfill(ctx, run, backfill, step, report)
	return nil
}

// CancelBackfill cancels a running backfill: the values after the one that
// runs do not run, and that value's update is canceled.
func (service *Service) CancelBackfill(name string, backfillID int64) error {
	service.mu.Lock()
	run := service.backfills[name]
	if run == nil || run.backfillID != backfillID {
		service.mu.Unlock()
		return ErrNotRunning
	}
	run.canceled = true
	run.cancel()
	service.mu.Unlock()
	<-run.done
	return nil
}

// RunningBackfill returns the id of the pipeline's running backfill.
func (service *Service) RunningBackfill(name string) (int64, bool) {
	service.mu.Lock()
	defer service.mu.Unlock()
	if run := service.backfills[name]; run != nil {
		return run.backfillID, true
	}
	return 0, false
}

func (service *Service) runBackfill(ctx context.Context, run *backfillRun, backfill observe.Backfill, step BackfillStep, report func(observe.Backfill)) {
	defer func() {
		service.mu.Lock()
		if service.backfills[backfill.Pipeline] == run {
			delete(service.backfills, backfill.Pipeline)
		}
		service.mu.Unlock()
		run.cancel()
		close(run.done)
	}()
	send := func() { report(backfill.Clone()) }
	send()
	for index := range backfill.Values {
		value := &backfill.Values[index]
		if value.State == observe.ValueCompleted {
			continue
		}
		if ctx.Err() != nil {
			break
		}
		*value = observe.BackfillValue{Value: value.Value, State: observe.ValueRunning}
		send()
		service.backfillValue(ctx, backfill.Pipeline, index, value, step, send)
		send()
		if value.State != observe.ValueCompleted {
			break
		}
	}
	service.mu.Lock()
	canceled := run.canceled
	service.mu.Unlock()
	completed, total := backfill.Counts()
	switch {
	case completed == total:
		backfill.State = observe.BackfillCompleted
	case canceled:
		backfill.State = observe.BackfillCanceled
	case ctx.Err() != nil:
		backfill.State = observe.BackfillInterrupted
		for index := range backfill.Values {
			if backfill.Values[index].State == observe.ValueRunning || backfill.Values[index].State == observe.ValueCanceled {
				backfill.Values[index].State = observe.ValueInterrupted
			}
		}
	default:
		backfill.State = observe.BackfillFailed
		for _, value := range backfill.Values {
			if value.State == observe.ValueFailed {
				backfill.Error = fmt.Sprintf("value %s failed: %s", value.Value, value.Error)
			}
		}
	}
	ended := time.Now().UTC()
	backfill.Ended = &ended
	send()
	service.rec.ServiceEvent(backfill.Pipeline, "backfill_ended", "info",
		fmt.Sprintf("backfill %d %s: %d of %d values completed", backfill.Number, backfill.State, completed, total))
}

// backfillValue runs one value and waits for its update to end.
func (service *Service) backfillValue(ctx context.Context, name string, index int, value *observe.BackfillValue, step BackfillStep, send func()) {
	fail := func(err error) {
		value.State, value.Error = observe.ValueFailed, err.Error()
		if ctx.Err() != nil {
			value.State, value.Error = observe.ValueCanceled, ""
		}
	}
	options, prepare, err := step(ctx, index, value.Value)
	if err != nil {
		fail(err)
		return
	}
	options.Backfill = true
	ticker := time.NewTicker(backfillPoll)
	defer ticker.Stop()
	var updateID int64
	for {
		updateID, err = service.RunWith(ctx, name, options, prepare)
		if !errors.Is(err, ErrBusy) {
			break
		}
		select {
		case <-ctx.Done():
			value.State = observe.ValueCanceled
			return
		case <-ticker.C:
		}
	}
	if err != nil {
		fail(err)
		return
	}
	value.UpdateID, value.SettingsHash = updateID, options.Settings
	send()
	canceling := false
	for {
		if update, found := service.rec.Update(name, updateID); found && update.State.Done() {
			value.Rows, value.RowsRead, value.DurationMS = update.Rows, update.RowsRead, update.DurationMS
			switch update.State {
			case observe.UpdateCompleted, observe.UpdateWaiting:
				value.State = observe.ValueCompleted
			case observe.UpdateCanceled:
				value.State = observe.ValueCanceled
			default:
				value.State, value.Error = observe.ValueFailed, update.Error
			}
			return
		}
		select {
		case <-ctx.Done():
			if !canceling && service.runCtx.Err() == nil {
				// A person canceled the backfill: cancel its update, and
				// wait for the update to end.
				canceling = true
				service.cancelUpdate(name, updateID)
			}
			if service.runCtx.Err() != nil {
				value.State = observe.ValueInterrupted
				return
			}
			select {
			case <-ticker.C:
			case <-service.runCtx.Done():
			}
		case <-ticker.C:
		}
	}
}

// cancelUpdate cancels the pipeline's update with the given id, when that
// update is still queued or running.
func (service *Service) cancelUpdate(name string, updateID int64) {
	if current, found := service.rec.CurrentSummary(name); !found || current.ID != updateID {
		return
	}
	_, _ = service.Cancel(name)
}
