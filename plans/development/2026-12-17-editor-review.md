# Editor review, 17 December 2026

Fix expression completion first. It can change a quoted value while leaving
the SQL looking valid. Next, make failed pastes unambiguous and give phone
users a direct route from a selected step to its settings.

## Scope and evidence

I opened [regions](http://127.0.0.1:8083/#/editor/regions) in Orca at
1440×900 and 1280×720 and checked mobile layouts at 390×844 and 320×568
with touch emulation. This was a four-step graph with two sources, an inner
join and the `regional_orders` materialized view. I selected steps, opened
dialogs, searched, changed the viewport and previewed rows. I made no live
draft edits, saves or deployments. The document response had the same SHA-1
before and after (`21f9146acb5b63d034528d0b02b4a5123aa42f6b`).

The server identified itself as `0e69b5567744+dirty`. The review branch
started at `1f0b23d`, including external table reads and the source picker.
The server also had manual rows, absent from that commit. To test accepting
suggestions and pasting data safely, I mounted the served components in
detached elements with local callbacks, separate from the live graph. Those
checks cover browser behavior only. I did not test on physical
phones, remote storage access or deployment.

## Findings in priority order

### 1. High · Completion can change the wrong text

In Join → Matching rows where, put the caret after `buyer` in
`left_rows.customer_id = right_rows.buyer_id` (offset 40). Ctrl+Space
offered `buyer_id` on mobile. In a detached `createPanel` with those five
input columns, Enter produced `right_rows.buyer_id_id`. In the same panel,
Ctrl+Space then Tab just before the closing quote in
`right_rows.region = 'co'` produced `right_rows.region = 'coalesce('`.
The latter changes the literal itself, so a syntax check can miss the mistake.

In `server/internal/ui/js/editor/panel.js`, `attachCompletion` matches the
word before the caret and stops the replacement at the caret.
`typeahead` in `js/components.js` keeps everything after that offset and
accepts the first entry on Tab. Determine the SQL token and selection at
acceptance, skip strings and comments, and replace the whole identifier
while preserving its qualifier. Test Enter, Tab and pointer selection in
the middle of a word and after moving the caret with the list open. Both
examples above should remain byte-for-byte unchanged.

### 2. High · A rejected manual paste can still submit the old rows

This finding applies to the live manual table component. In a detached
`manualData` form, start with `id,region\n1,West`. Paste
`1\tEast\n2` into row 1, column 1, using a tab and newline. The status
said “Row 2 needs 2 fields.” Add data stayed enabled. Its local callback
received the old West row. The grid kept the original data safely, but a
person continuing after the error could use the wrong lookup table.

In `js/editor/manual.js`, keep the prior grid and say “Paste failed. Rows
unchanged.” Disable Add data and Update data until a successful edit or an
explicit choice to keep the previous rows. Test malformed and oversized
pastes, recovery and cancellation. A rejected paste must never look applied.

### 3. High · On a phone, selection and editing happen a screen apart

At 390×844, reload, choose Fit and select Join. The outline changed, but
the first view still ended at SQL. The form started at y=1215 and the
condition at y=1311 CSS pixels. Scrolling past the canvas and SQL exposed
the controls. Show rows brought the preview into view correctly.

At 320×568 the initial canvas showed the two sources and the Join ports.
At 390×844 Fit reduced a 208×68 card to about 82×27. At 1440×900 the
initial view showed only about 37 pixels of the output card. The deliberate
full-size opening view in `js/editor/canvas.js` helps legibility on long
graphs. Forcing Fit on every load would make the phone problem worse.

In `js/pages/editor.js`, expose an “Edit Join” action beside the selected
step on narrow screens. Open the settings in view and return to that step
on dismissal. Keep Fit as an overview and allow a tap to zoom to a readable
step. At each width, verify that a user can find the output, read the
condition and return to the same selection without hunting through panels.

### 4. Medium · Join suggestions mix the two inputs

The panel grouped all five columns as passive chips. The connected inputs
showed source summaries without the aliases. At 1280×720 Ctrl+Space after
`right_rows.` (offset 35) left the list closed. In the detached Join panel
`right_rows.a` offered `amount` from the left table and `abs(`. Picking
the first yielded `right_rows.amount`. The right input contains only
`buyer_id` and `region`.

Group typed columns by input and insert qualified names on tap or keyboard
activation. After a dot offer just that input's columns, including when
the prefix is empty. Test the two columns above and a second fixture with
the same column name on both sides. Offer a left/right key pair as a
starting point, as envisaged in the [editor design, section 5](2026-12-11-workspace-editor.md).

### 5. Medium · The picker loses the table's identity on return

The catalog identified `main.ingest.orders`. On desktop its Read table
card and read-only Table field showed only the leading part of the absolute
path, hiding `orders`. Choose table offered both external tables with
identical “Use table” actions and no current marker. It also offered
“Focus output” for this pipeline during replacement, which navigates away
from the source instead of replacing it.

Resolve the current location against the pipeline's inventory for display.
Show its qualified name in the card and panel, with the full path available
on demand. Mark the current table in the picker and separate navigation
from replacement. Test with two tables sharing a basename and an unmatched
path. For the latter show the path tail without guessing a catalog name.

### 6. Medium · Expression help depends on knowing a prefix

The live registry exposed 34 scalar and six aggregate functions. Filter,
Add a column and Join use expression fields. Pick columns and Group by
complete column names. Totals also offers aggregates. The live palette had
no separate Distinct or general projection step. The generated SQL pane
was a display. These observations describe this editor build only.

The detached empty Join field gave no choices on Ctrl+Space. After `abs(`
the list contained five columns and seven functions, including the string
column `region`. The code caps matches at 12 and puts documentation in a
hover title. Provide a visible, searchable function and column list that
works on touch, with signatures and examples readable without hover. Check
that a user can discover `sum` from an empty Totals field, see its argument
help, and return to typing without inserting a suggestion.

## Behavior to preserve

- At 390×844, Add source → Catalog table → search `buyer_id` narrowed three
  tables to one, expanded all five typed columns and offered Focus output
  for this pipeline. That action brought `regional_orders` into view.
- Manual table showed the SQL storage warning and byte budget. Local files
  offered to add a step and browse. Amazon S3 and Azure Data Lake Storage
  exposed folder and JSON/CSV controls. Kafka and Delta were explicitly
  unavailable on this server. The Azure example was clipped at phone width,
  so put a complete, wrapping example below the field.
- Join showed a boolean result. Show rows reported seven sampled source
  rows, four output rows and “nothing written”. Keep that distinction
  visible alongside the input comparison when adjusting the mobile layout.
