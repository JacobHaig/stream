package server

import (
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/uhstray-io/stream/internal/contracts"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/plan"
)

// pipelineQuality is GET /api/pipelines/{p}/quality: the quality
// dimensions of every table of a pipeline (ADR-0038).
type pipelineQuality struct {
	Pipeline string                   `json:"pipeline"`
	Tables   []contracts.TableQuality `json:"tables"`
}

// tableAnswer is GET /api/tables/{p}/{t}: the table with its quality
// dimensions, which are absent for a pipeline built in Go code.
type tableAnswer struct {
	observe.Table
	Quality []contracts.Dimension `json:"quality,omitempty"`
}

func (srv *Server) handleQuality(writer http.ResponseWriter, request *http.Request) {
	name := request.PathValue("p")
	if _, found := srv.pipelineOr404(writer, name); !found {
		return
	}
	planned, err := srv.planOf(name)
	if err != nil {
		writeError(writer, http.StatusUnprocessableEntity, "cannot report the quality of "+name+": "+err.Error())
		return
	}
	history := srv.rec.History(name)
	fresh := srv.svc.Freshness(name)
	answer := pipelineQuality{Pipeline: name, Tables: []contracts.TableQuality{}}
	for _, table := range planned.Tables {
		answer.Tables = append(answer.Tables, contracts.TableQuality{Table: table.Name,
			Dimensions: measureQuality(table, history, fresh)})
	}
	writeJSON(writer, http.StatusOK, answer)
}

// tableQuality is the quality dimensions of one table, or nil when the
// pipeline has no plan to read them from.
func (srv *Server) tableQuality(pipeline, name string) []contracts.Dimension {
	planned, err := srv.planOf(pipeline)
	if err != nil {
		return nil
	}
	for _, table := range planned.Tables {
		if table.Name == name {
			return measureQuality(table, srv.rec.History(pipeline), srv.svc.Freshness(pipeline))
		}
	}
	return nil
}

// measureQuality sorts what a table declares into the quality dimensions
// and sets their status from the last update that completed the table (its
// expectation counts and the gates that failed) and from its freshness
// reading.
func measureQuality(table *plan.Table, history []*observe.Update, fresh []observe.FreshnessStatus) []contracts.Dimension {
	dimensions := contracts.Declared(contracts.PromiseOf(table.Name, table), table.Properties)
	var measured contracts.Measurement
	for index := len(history) - 1; index >= 0 && !measured.Completed; index-- {
		update := history[index]
		for _, flow := range update.Flows {
			if flow.Table != table.Name || flow.State != observe.FlowCompleted {
				continue
			}
			measured.Completed = true
			measured.Update = strconv.FormatInt(update.ID, 10)
			measured.Expectations = map[string]contracts.Counts{}
			for _, result := range flow.Expectations {
				measured.Expectations[result.Name] = contracts.Counts{Passed: result.Passed, Failed: result.Failed}
			}
			measured.FailedGates = map[string]string{}
			for _, gate := range flow.Gates {
				if !gate.Passed && gate.Severity != "" {
					measured.FailedGates[gate.Name] = gate.Severity
				}
			}
			break
		}
	}
	for _, status := range fresh {
		if status.Table != table.Name {
			continue
		}
		measured.Freshness = status.Level
		measured.FreshnessDetail = fmt.Sprintf("%s behind, may be %s", seconds(status.AgeSeconds), seconds(status.ErrorAfterSeconds))
		// The pipeline's own freshness block bounds tables that declare
		// none; it is the rule the reading is measured against.
		for index := range dimensions {
			if dimensions[index].Name == contracts.Timeliness && len(dimensions[index].Rules) == 0 {
				dimensions[index].Rules = []contracts.Rule{{Source: contracts.SourcePipeline,
					Text: fmt.Sprintf("%s, error after %s", status.Measure, seconds(status.ErrorAfterSeconds))}}
			}
		}
	}
	return contracts.Measure(dimensions, measured)
}

// seconds formats a number of seconds as a duration, such as "1m30s".
func seconds(value float64) string {
	return (time.Duration(value * float64(time.Second))).Round(time.Second).String()
}
