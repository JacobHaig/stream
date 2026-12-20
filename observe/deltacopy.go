package observe

import (
	"context"

	"github.com/uhstray-io/stream/internal/deltacopy"
	"github.com/uhstray-io/stream/plan"
)

// DeltaCopyOf returns the Delta copy that a table's properties ask for,
// with what the copy's latest commit holds; nil when the table has no
// copy. A property it cannot read, or a copy it cannot read, shows as
// Error.
func DeltaCopyOf(ctx context.Context, location string, properties map[string]string) *TableDeltaCopy {
	settings, err := plan.DeltaCopyOf(properties, location)
	if err != nil {
		return &TableDeltaCopy{Error: err.Error()}
	}
	if !settings.On() {
		return nil
	}
	out := &TableDeltaCopy{Location: settings.Location, Weights: settings.Weights.String()}
	status, err := deltacopy.Latest(ctx, settings.Location)
	if err != nil {
		out.Error = err.Error()
		return out
	}
	if !status.Found {
		return out
	}
	when := status.Time
	out.Written, out.DeltaVersion, out.TableVersion, out.Epoch, out.Time = true, status.DeltaVersion, status.TableVersion, status.Epoch, &when
	out.Files, out.Rows, out.Bytes = status.Files, status.Rows, status.Bytes
	return out
}
