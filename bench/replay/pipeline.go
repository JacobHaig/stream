package replay

import (
	"fmt"
	"strings"

	"github.com/uhstray-io/stream/internal/sql/ast"
)

// PipelineName is the name of the replay pipeline.
const PipelineName = "replay"

// SQL returns the pipeline, reading the two folders under landing, which
// is a path or any storage URL (a mem:// URL keeps the input out of the
// file system).
//
// Bronze keeps every delivered view record. AUTO CDC on event_id, ordered
// by version, turns it into one row per view: a file sent twice changes
// nothing, and a correction (version 2) wins over the original whatever
// order they arrive in. The has_user expectation drops views without a
// user. Users get AUTO CDC on id, ordered by seq, as the current row (SCD
// type 1, where a delete leaves a tombstone) and as history (SCD type 2).
// The gold views aggregate per hour, per page and device, and per country
// of the current user.
//
// A Money size reads each view's price as an exact DECIMAL(10, 2), through
// a schema hint, and adds the gold view revenue_per_page: the count, the
// sum and the mean of the prices per page.
func SQL(landing string, size Size) string {
	q := ast.QuoteString
	landing = strings.TrimSuffix(strings.ReplaceAll(landing, `\`, "/"), "/")
	views := q(landing + "/views")
	users := q(landing + "/users")
	hints, revenue := "", ""
	if size.Money {
		hints = ", schemaHints => 'price DECIMAL(10, 2)'"
		revenue = `
-- Gold: the count, sum and mean of the exact prices per page.
CREATE OR REFRESH MATERIALIZED VIEW revenue_per_page AS
SELECT page, count(price) AS priced, sum(price) AS revenue, avg(price) AS mean_price
FROM events
GROUP BY page;
`
	}
	return fmt.Sprintf(`-- Bronze: every view record, as delivered.
CREATE OR REFRESH STREAMING TABLE events_raw AS
SELECT * FROM STREAM read_files(%[1]s, format => 'json'%[3]s);

-- Silver: the latest version of each view that has a user.
CREATE OR REFRESH STREAMING TABLE events (
  CONSTRAINT has_user EXPECT (user_id IS NOT NULL) ON VIOLATION DROP ROW
);

CREATE FLOW events_cdc AS AUTO CDC INTO events
FROM STREAM(events_raw)
KEYS (event_id)
SEQUENCE BY version
STORED AS SCD TYPE 1;

-- Silver: the current row of each user.
CREATE OR REFRESH STREAMING TABLE users;

CREATE FLOW users_cdc AS AUTO CDC INTO users
FROM STREAM read_files(%[2]s, format => 'csv')
KEYS (id)
APPLY AS DELETE WHEN op = 'delete'
SEQUENCE BY seq
COLUMNS * EXCEPT (op, seq)
STORED AS SCD TYPE 1;

-- Silver: every version of each user.
CREATE OR REFRESH STREAMING TABLE users_history;

CREATE FLOW users_history_cdc AS AUTO CDC INTO users_history
FROM STREAM read_files(%[2]s, format => 'csv')
KEYS (id)
APPLY AS DELETE WHEN op = 'delete'
SEQUENCE BY seq
COLUMNS * EXCEPT (op, seq)
STORED AS SCD TYPE 2;

-- Gold: views and latency per hour of event time.
CREATE OR REFRESH MATERIALIZED VIEW views_per_hour AS
SELECT date_trunc('HOUR', ts) AS hour, count(*) AS views, sum(latency_ms) AS latency_total
FROM events
GROUP BY date_trunc('HOUR', ts);

-- Gold: views and latency per page and device.
CREATE OR REFRESH MATERIALIZED VIEW views_per_page AS
SELECT page, device, count(*) AS views, sum(latency_ms) AS latency_total
FROM events
GROUP BY page, device;

-- Gold: views per country of the current user.
CREATE OR REFRESH MATERIALIZED VIEW views_per_country AS
SELECT country, count(*) AS views
FROM events JOIN users ON user_id = id
GROUP BY country;
%[4]s`, views, users, hints, revenue)
}

// ProjectYAML is the stream.yaml written into the run folder: it points
// 'stream serve', 'stream run' and 'stream show' at the run's tables and
// checkpoints, and names the pipeline as Run does, so they continue from
// where Run stopped.
const ProjectYAML = `storage: ./lake/tables
checkpoints: ./lake/checkpoints
defaults:
  trigger: continuous
pipelines:
  - name: replay
    sql: pipeline
`

// EstimateBytes is about how many bytes of input size delivers.
func EstimateBytes(size Size) int64 {
	return int64(size.Slots) * int64(size.Events) * 135
}
