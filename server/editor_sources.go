package server

import (
	"context"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"

	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/internal/editor"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/source/kafka"
	"github.com/uhstray-io/stream/table"
)

type editorConnector struct {
	ConnectorID string `json:"id"`
	Label       string `json:"label"`
	Available   bool   `json:"available"`
	Description string `json:"description"`
}

var editorConnectors = []editorConnector{
	{"catalog", "Catalog table", true, "Read a Stream table or materialized view and follow its changes."},
	{"manual", "Manual table", editor.Kinds["read_manual"] != nil, "Enter a small lookup table. Its rows are saved in the pipeline SQL."},
	{"local", "Local files", true, "Read CSV or JSON from a landing folder on the server."},
	{"s3", "Amazon S3", true, "Read CSV or JSON from an s3:// bucket using the server's credentials."},
	{"adls", "Azure Data Lake Storage", true, "Read CSV or JSON from an abfss:// folder with server credentials."},
	{"kafka", "Apache Kafka", false, "Read a topic through a server connection profile."},
	{"delta", "Delta Lake", true, "Choose the folder containing the Delta transaction log and Parquet files."},
}

type editorTable struct {
	Catalog      string           `json:"catalog"`
	Schema       string           `json:"schema"`
	Name         string           `json:"name"`
	Location     string           `json:"location"`
	Type         string           `json:"type"`
	Columns      []catalog.Column `json:"columns"`
	SamePipeline bool             `json:"same_pipeline"`
}

// The picker and the request guard use the same inventory, including tables
// found on disk when their producing pipeline is not running.
func (srv *Server) editorTables(ctx context.Context, pipeline string) ([]editorTable, error) {
	entries, err := srv.catalogReader().Entries(ctx)
	tables := make([]editorTable, 0, len(entries))
	for _, entry := range entries {
		if entry.Format != catalog.FormatStream || entry.Location == "" {
			continue
		}
		location := entry.Location
		if !strings.Contains(location, "://") && !filepath.IsAbs(location) {
			absolute, resolveErr := filepath.Abs(location)
			if resolveErr != nil {
				return nil, resolveErr
			}
			location = absolute
		}
		columns := entry.Columns
		if columns == nil {
			columns = []catalog.Column{}
		}
		tables = append(tables, editorTable{
			Catalog: entry.Catalog, Schema: entry.Schema, Name: entry.Name,
			Location: location, Type: entry.Type, Columns: columns,
			SamePipeline: entry.Pipeline != "" && entry.Pipeline == pipeline,
		})
	}
	return tables, err
}

func (srv *Server) handleEditorSources(writer http.ResponseWriter, request *http.Request) {
	ctx, cancel := background(request)
	defer cancel()
	tables, err := srv.editorTables(ctx, request.URL.Query().Get("pipeline"))
	profiles := kafka.Connections()
	connectors := append([]editorConnector(nil), editorConnectors...)
	for index, item := range connectors {
		if item.ConnectorID == "kafka" {
			connectors[index].Available = len(profiles) > 0
		}
	}
	result := map[string]any{"tables": tables, "connectors": connectors, "kafka_connections": profiles}
	if err != nil {
		result["error"] = err.Error()
	}
	for index := range tables {
		item := &tables[index]
		if len(item.Columns) == 0 {
			if schema, readErr := table.Rows(item.Name, item.Location).Schema(ctx); readErr == nil && schema != nil {
				item.Columns = catalog.Columns(schema)
			}
		}
	}
	writeJSON(writer, http.StatusOK, result)
}

// A draft can outlive the picker or arrive without it. Only open a table
// selected from this catalog, and never tail an output of the same graph.
func (srv *Server) checkEditorSources(ctx context.Context, document *editor.Document) error {
	var allowed map[string]editorTable
	var outputs map[string]bool
	for _, node := range document.Nodes {
		// A table read by its name is one the pipeline may read when it
		// runs: the planner looks it up among the project's tables and
		// never opens a path for it.
		if node.Kind != "read_table" || node.Fields["location"] == "" || editor.TableName(node.Fields["location"]) {
			continue
		}
		if allowed == nil {
			tables, err := srv.editorTables(ctx, document.Pipeline)
			if err != nil && len(tables) == 0 {
				return fmt.Errorf("load source catalog: %w", err)
			}
			allowed = make(map[string]editorTable, len(tables))
			for _, item := range tables {
				allowed[item.Location] = item
			}
			outputs = make(map[string]bool)
			for _, output := range document.Nodes {
				if output.Kind == "streaming_table" || output.Kind == "materialized_view" {
					location := plan.TableLocation(srv.cfg.storage, output.Field("name"))
					outputs[catalog.LocationKey(location)] = true
				}
			}
		}
		item, found := allowed[node.Fields["location"]]
		if !found {
			return fmt.Errorf("select an existing table from the source catalog")
		}
		if item.SamePipeline {
			return fmt.Errorf("connect the existing %s step directly instead of reading this pipeline's own table", item.Name)
		}
		if outputs[catalog.LocationKey(item.Location)] {
			return fmt.Errorf("choose a different output name: %s is also an input", item.Name)
		}
	}
	return nil
}
