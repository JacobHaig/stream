# contrast

Measures the dashboard's colour tokens against WCAG AA, in light and in dark.

```
go run ./internal/tools/contrast              every pair, worst margin first
go run ./internal/tools/contrast -gate        only failures; exit 1 if any
go run ./internal/tools/contrast -theme dark  one theme
```

`go test ./internal/tools/contrast` runs the same gate, so a colour change in
`server/internal/ui/css/tokens.css` that drops a pair below its level fails the build
with the pair and the measured ratio named.

## What it measures

`tokens.css` writes every colour once, as `light-dark(<light>, <dark>)`. The
tool parses that file, resolves both sides (following a `var(--other)` chain),
and measures the foreground/background combinations the UI actually draws.
Those combinations are a table in `pairs.go`, each with the level WCAG AA asks
of it:

| level | ratio | what |
| --- | --- | --- |
| `LevelText` | 4.5 | body text, table cells, labels, links, badge text, button labels |
| `LevelLarge` | 3.0 | text at 18.66px bold or 24px and up |
| `LevelMark` | 3.0 | a mark that carries meaning: a status dot, a chart series, a control's only edge, the focus ring |

A translucent colour is composited onto its background first, because that is
what the eye sees. A `-soft` badge background is composited onto the panel for
the same reason.

Both themes must clear the level: the reader picks the side, not the designer.

## Adding a pair

Add an entry to `Pairs` when a page starts drawing a new combination. Do not
add one the UI never draws — a ratio nobody can see is a ratio nobody should
have to keep green. A pair that names a token `tokens.css` does not define is
an error, not a skip.
