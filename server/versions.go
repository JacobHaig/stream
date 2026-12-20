package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/inspect"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/table"
)

// The routes over a table's versions: its tags, and a keyed diff of two
// versions. A tag is created and deleted on the table's storage directly
// (table.CreateTag), so it is safe beside a running pipeline. Reading
// needs the viewer role, creating and deleting a tag the editor role (see
// routeAccess).

func (server *Server) versionRoutes(api func(string, func(http.ResponseWriter, *http.Request))) {
	api("GET /api/tables/{p}/{t}/tags", server.handleTags)
	api("GET /api/tables/{p}/{t}/diff", server.handleDiff)
	api("POST /api/tables/{p}/{t}/tags", server.handleTagCreate)
	api("DELETE /api/tables/{p}/{t}/tags/{name}", server.handleTagDelete)
}

// tagsOf returns the tags of a table as the API shows them.
func tagsOf(tags []table.Tag) []observe.TableTag {
	out := make([]observe.TableTag, 0, len(tags))
	for _, tag := range tags {
		out = append(out, observe.TableTag{Name: tag.Name, Version: tag.Version, Created: tag.Created, CreatedBy: tag.CreatedBy, Note: tag.Note})
	}
	return out
}

func (server *Server) handleTags(writer http.ResponseWriter, request *http.Request) {
	info, pipeline, found := server.tableOr404(writer, request)
	if !found {
		return
	}
	ctx, cancel := background(request)
	defer cancel()
	tags, err := table.Tags(ctx, info.Location)
	if err != nil {
		writeError(writer, http.StatusUnprocessableEntity, "cannot list the tags of "+info.Name+": "+err.Error())
		return
	}
	writeJSON(writer, http.StatusOK, map[string]any{"pipeline": pipeline, "table": info.Name, "tags": tagsOf(tags)})
}

// tagRequest is the body of POST /api/tables/{p}/{t}/tags.
type tagRequest struct {
	Name    string `json:"name"`
	Version int64  `json:"version"`
	Note    string `json:"note"`
}

func (server *Server) handleTagCreate(writer http.ResponseWriter, request *http.Request) {
	info, _, found := server.tableOr404(writer, request)
	if !found {
		return
	}
	var body tagRequest
	decoder := json.NewDecoder(http.MaxBytesReader(writer, request.Body, 1<<16))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&body); err != nil {
		writeError(writer, http.StatusBadRequest, "the body must be JSON: {\"name\": \"...\", \"version\": N, \"note\": \"...\"}: "+err.Error())
		return
	}
	if err := table.CheckTagName(body.Name); err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	if body.Version < 0 {
		writeError(writer, http.StatusBadRequest, "version must be a version of the table, from 1 (or 0 for the latest)")
		return
	}
	if strings.ContainsAny(body.Note, "\r\n") || len(body.Note) > 500 {
		writeError(writer, http.StatusBadRequest, "note must be one line of at most 500 bytes")
		return
	}
	ctx, cancel := background(request)
	defer cancel()
	created, err := table.CreateTag(ctx, info.Location, table.Tag{Name: body.Name, Version: body.Version, CreatedBy: actorOf(request), Note: body.Note})
	switch {
	case errors.Is(err, table.ErrTagExists), errors.Is(err, table.ErrCleanUpRunning):
		writeError(writer, http.StatusConflict, err.Error())
		return
	case err != nil:
		writeError(writer, http.StatusUnprocessableEntity, "cannot tag "+info.Name+": "+err.Error())
		return
	}
	writeJSON(writer, http.StatusCreated, tagsOf([]table.Tag{created})[0])
}

func (server *Server) handleTagDelete(writer http.ResponseWriter, request *http.Request) {
	info, _, found := server.tableOr404(writer, request)
	if !found {
		return
	}
	name := request.PathValue("name")
	ctx, cancel := background(request)
	defer cancel()
	err := table.DeleteTag(ctx, info.Location, name)
	switch {
	case errors.Is(err, table.ErrNoTag):
		writeError(writer, http.StatusNotFound, "table "+info.Name+" has no tag "+strconv.Quote(name))
		return
	case err != nil:
		writeError(writer, http.StatusUnprocessableEntity, "cannot delete the tag: "+err.Error())
		return
	}
	writeJSON(writer, http.StatusOK, map[string]string{"deleted": name})
}

// versionDiff is the answer of GET /api/tables/{p}/{t}/diff.
type versionDiff struct {
	Pipeline string `json:"pipeline"`
	Table    string `json:"table"`
	inspect.VersionDiff
}

func (server *Server) handleDiff(writer http.ResponseWriter, request *http.Request) {
	info, pipeline, found := server.tableOr404(writer, request)
	if !found {
		return
	}
	query := request.URL.Query()
	older, err := strconv.ParseInt(query.Get("from"), 10, 64)
	if err != nil || older < 1 {
		writeError(writer, http.StatusBadRequest, "from must be a version of the table, from 1")
		return
	}
	sample, err := intParam(request, "sample", 10, 100)
	if err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	ctx, cancel := background(request)
	defer cancel()
	var newer int64
	if text := query.Get("to"); text != "" {
		if newer, err = strconv.ParseInt(text, 10, 64); err != nil || newer < 1 {
			writeError(writer, http.StatusBadRequest, "to must be a version of the table, from 1")
			return
		}
	} else if newer, err = table.LatestVersion(ctx, info.Location); err != nil {
		writeError(writer, http.StatusUnprocessableEntity, err.Error())
		return
	}
	options := inspect.DiffOptions{Sample: sample, Key: info.Key, KeySource: info.KeySource}
	if text := strings.TrimSpace(query.Get("key")); text != "" {
		options.Key, options.KeySource = nil, inspect.KeyGiven
		for _, column := range strings.Split(text, ",") {
			if column = strings.TrimSpace(column); column != "" {
				options.Key = append(options.Key, column)
			}
		}
	}
	diff, err := inspect.CompareVersions(ctx, info.Location, older, newer, options)
	if err != nil {
		writeError(writer, http.StatusUnprocessableEntity, "cannot compare the versions of "+info.Name+": "+err.Error())
		return
	}
	writeJSON(writer, http.StatusOK, versionDiff{Pipeline: pipeline, Table: info.Name, VersionDiff: diff})
}
