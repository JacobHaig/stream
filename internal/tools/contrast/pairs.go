package main

// The pairs the dashboard actually draws.
//
// Each entry names a foreground token, the background token it sits on, and
// the level WCAG AA asks of it. Both themes must clear the level, because
// every pair is one light-dark() token and the user picks the side.
//
// Levels:
//
//	LevelText   4.5  normal text: body, table cells, labels, links, badge
//	                 text, button labels, placeholders
//	LevelLarge  3.0  text at or above 18.66px bold / 24px: the page title
//	                 (--text-xl) and a KPI value
//	LevelMark   3.0  something that is not text but carries meaning: a status
//	                 dot, a chart series, a bar, a hairline that separates two
//	                 regions, the focus ring
//
// Add a pair when a page starts drawing one. Do not add a pair the UI never
// draws: a ratio nobody can see is a ratio nobody should have to keep.

const (
	LevelText  = 4.5
	LevelLarge = 3.0
	LevelMark  = 3.0
)

// Pair is one measurement the gate makes.
type Pair struct {
	Foreground string
	Background string
	Level      float64
	Where      string
}

// Pairs is every measurement, grouped by what draws it.
var Pairs = []Pair{
	// ---- body text on each surface ----------------------------------------
	{"text-primary", "surface-page", LevelText, "body text on the page"},
	{"text-primary", "surface-panel", LevelText, "body text in a panel"},
	{"text-primary", "surface-raised", LevelText, "a table header row's own text"},
	{"text-primary", "surface-hover", LevelText, "a hovered table row"},
	{"text-primary", "surface-code", LevelText, "a code block"},
	{"text-secondary", "surface-panel", LevelText, "secondary text in a panel"},
	{"text-secondary", "surface-raised", LevelText, "an operator's expression"},
	{"text-secondary", "surface-code", LevelText, "the body of a code block"},
	{"text-muted", "surface-page", LevelText, "the page subtitle"},
	{"text-muted", "surface-panel", LevelText, "a .muted label"},
	{"text-muted", "surface-raised", LevelText, "a table column heading"},
	{"text-faint", "surface-panel", LevelText, "a .faint label"},
	{"text-faint", "surface-raised", LevelText, "a histogram's axis, an expression sigil"},
	{"text-on-accent", "accent-solid", LevelText, "a primary button's label"},
	{"text-on-accent", "status-error-solid", LevelText, "a destructive button's label"},

	// ---- links and the accent ---------------------------------------------
	{"accent", "surface-page", LevelText, "a link on the page"},
	{"accent", "surface-panel", LevelText, "a link in a panel"},
	{"accent", "surface-raised", LevelText, "a link in a table header"},
	{"accent", "accent-soft", LevelText, "the active nav item, a selected row"},
	{"accent-solid", "surface-panel", LevelMark, "the focused tab's underline"},
	{"focus-ring-color", "surface-page", LevelMark, "the focus ring on the page"},
	{"focus-ring-color", "surface-panel", LevelMark, "the focus ring in a panel"},

	// ---- status text -------------------------------------------------------
	{"status-ok-fg", "surface-panel", LevelText, "Completed, in a table"},
	{"status-ok-fg", "status-ok-soft", LevelText, "the Completed badge"},
	{"status-running-fg", "surface-panel", LevelText, "Running, in a table"},
	{"status-running-fg", "status-running-soft", LevelText, "the Running badge"},
	{"status-warning-fg", "surface-panel", LevelText, "Waiting, in a table"},
	{"status-warning-fg", "status-warning-soft", LevelText, "the Waiting badge"},
	{"status-error-fg", "surface-panel", LevelText, "Failed, in a table"},
	{"status-error-fg", "status-error-soft", LevelText, "the Failed badge"},
	{"status-waiting-fg", "surface-panel", LevelText, "Queued, in a table"},
	{"status-waiting-fg", "status-waiting-soft", LevelText, "the Queued badge"},
	{"status-blocked-fg", "surface-panel", LevelText, "Paused, in a table"},
	{"status-blocked-fg", "status-blocked-soft", LevelText, "the Paused badge"},
	{"status-recompute-fg", "surface-panel", LevelText, "Recomputing, in a table"},
	{"status-recompute-fg", "status-recompute-soft", LevelText, "the Recomputing badge"},

	// ---- status marks ------------------------------------------------------
	{"status-ok-solid", "surface-panel", LevelMark, "a Completed dot, an ok bar"},
	{"status-running-solid", "surface-panel", LevelMark, "a Running dot, the progress bar"},
	{"status-warning-solid", "surface-panel", LevelMark, "a Waiting dot"},
	{"status-error-solid", "surface-panel", LevelMark, "a Failed dot, a removed-rows bar"},
	{"status-waiting-solid", "surface-panel", LevelMark, "a Queued dot"},
	{"status-blocked-solid", "surface-panel", LevelMark, "an Idle dot"},
	{"status-recompute-solid", "surface-panel", LevelMark, "a Recomputing dot"},
	{"status-ok-solid", "surface-sunken", LevelMark, "a node's state strip on the DAG canvas"},
	{"status-error-solid", "surface-sunken", LevelMark, "a failed node's outline"},
	{"status-running-solid", "surface-sunken", LevelMark, "a live edge on the DAG"},

	// ---- data types --------------------------------------------------------
	{"type-string", "surface-panel", LevelText, "a STRING column's type"},
	{"type-number", "surface-panel", LevelText, "a BIGINT column's type"},
	{"type-bool", "surface-panel", LevelText, "a BOOLEAN column's type"},
	{"type-time", "surface-panel", LevelText, "a TIMESTAMP column's type"},
	{"type-binary", "surface-panel", LevelText, "a BINARY column's type"},
	{"type-complex", "surface-panel", LevelText, "a STRUCT column's type"},
	{"type-null", "surface-panel", LevelText, "a null cell"},

	// ---- diffs -------------------------------------------------------------
	{"diff-added-fg", "surface-panel", LevelText, "an added-rows count"},
	{"diff-added-fg", "diff-added-soft", LevelText, "an added row"},
	{"diff-removed-fg", "surface-panel", LevelText, "a removed-rows count"},
	{"diff-removed-fg", "diff-removed-soft", LevelText, "a removed row"},
	{"diff-changed-fg", "surface-panel", LevelText, "a changed value"},
	{"diff-changed-fg", "diff-changed-soft", LevelText, "a changed row"},

	// ---- table kinds and medallion layers ----------------------------------
	{"kind-source", "surface-panel", LevelText, "the Source chip"},
	{"kind-streaming-table", "surface-panel", LevelText, "the Streaming table chip"},
	{"kind-materialized-view", "surface-panel", LevelText, "the Materialized view chip"},
	{"kind-view", "surface-panel", LevelText, "the View chip"},
	{"kind-sink", "surface-panel", LevelText, "the Sink chip"},
	{"kind-external", "surface-panel", LevelText, "the External table chip"},
	{"kind-auto-cdc", "surface-panel", LevelText, "the AUTO CDC table chip"},
	// A kind chip is drawn on --surface-raised, and a graph node's kind code
	// on a faint tint of the panel. Each kind has to read on the chip too.
	{"kind-source", "surface-raised", LevelText, "the Source chip's own background"},
	{"kind-streaming-table", "surface-raised", LevelText, "the Streaming table chip's own background"},
	{"kind-materialized-view", "surface-raised", LevelText, "the Materialized view chip's own background"},
	{"kind-auto-cdc", "surface-raised", LevelText, "the AUTO CDC table chip's own background"},
	{"kind-view", "surface-raised", LevelText, "the View chip's own background"},
	{"kind-sink", "surface-raised", LevelText, "the Sink chip's own background"},
	{"kind-external", "surface-raised", LevelText, "the External table chip's own background"},
	{"layer-bronze", "surface-panel", LevelText, "the Bronze chip"},
	{"layer-silver", "surface-panel", LevelText, "the Silver chip"},
	{"layer-gold", "surface-panel", LevelText, "the Gold chip"},

	// ---- update stages, on the Gantt track ---------------------------------
	// A segment is drawn inside the track, not on the panel, so the track is
	// what it has to be told apart from. --stage-wait is that track: it is a
	// ground, and measuring it against the panel would say nothing.
	{"stage-plan", "stage-wait", LevelMark, "the plan segment in the track"},
	{"stage-read", "stage-wait", LevelMark, "the read segment in the track"},
	{"stage-compute", "stage-wait", LevelMark, "the compute segment in the track"},
	{"stage-write", "stage-wait", LevelMark, "the write segment in the track"},
	{"stage-checkpoint", "stage-wait", LevelMark, "the checkpoint segment in the track"},
	{"stage-offset-log", "stage-wait", LevelMark, "the offset_log segment in the track"},
	{"stage-plan", "surface-panel", LevelMark, "the plan segment, and its legend swatch"},
	{"stage-read", "surface-panel", LevelMark, "the read segment, and its legend swatch"},
	{"stage-compute", "surface-panel", LevelMark, "the compute segment, and its legend swatch"},
	{"stage-write", "surface-panel", LevelMark, "the write segment, and its legend swatch"},
	{"stage-checkpoint", "surface-panel", LevelMark, "the checkpoint segment, and its legend swatch"},
	{"stage-offset-log", "surface-panel", LevelMark, "the offset_log segment, and its legend swatch"},

	// ---- charts ------------------------------------------------------------
	{"series-1", "surface-panel", LevelMark, "the first chart series"},
	{"series-2", "surface-panel", LevelMark, "the second chart series"},
	{"series-3", "surface-panel", LevelMark, "the third chart series"},
	{"series-4", "surface-panel", LevelMark, "the fourth chart series"},
	{"series-5", "surface-panel", LevelMark, "the fifth chart series"},
	{"series-6", "surface-panel", LevelMark, "the sixth chart series"},
	{"series-7", "surface-panel", LevelMark, "the seventh chart series"},
	{"series-8", "surface-panel", LevelMark, "the eighth chart series"},
	{"chart-label", "surface-panel", LevelText, "an axis label"},
	{"chart-axis", "surface-panel", LevelMark, "the zero axis"},

	// ---- structure ---------------------------------------------------------
	{"border-control", "surface-panel", LevelMark, "a button or an input in a panel"},
	{"border-control", "surface-page", LevelMark, "a button on the page"},
	{"border-control", "surface-raised", LevelMark, "a select in a toolbar"},
}
