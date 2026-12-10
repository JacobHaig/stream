# shortnames

A check that reports every one- or two-character name the Go code in this
repo declares.

```sh
make names           # list every violation
make names-check     # the gate; runs inside make check
make names-baseline  # record progress; a count may only go down
```

Each line reads:

```
examples/sql-many-files/main.go:72:12: name "t" (range value) — use a descriptive name
```

The exit code is 1 when the run has something to report and 2 when the tool
itself fails.

## Why

A name has to say what the thing is. When it does not, the reader stops and
traces back to the declaration, and the cost grows every time the name is
used further down:

```go
for _, t := range e.Status()[0].Tables {
    for _, rule := range t.Expectations {
```

To read the inner loop you first have to look up a line to learn that `t` is
probably a table, and `e` two steps further back. Spell both out and the
loop reads on its own:

```go
for _, table := range pipelineEngine.Status()[0].Tables {
    for _, rule := range table.Expectations {
```

Three characters is enough for a real word: `row`, `key`, `sum`, `ctx`, `eng`.
Two is not, so two is where the check draws the line.

## What it reports

Every declaration of a name for a *value*:

| | |
|---|---|
| `:=` | short variable declarations |
| `var`, `const` | locals and package level |
| parameters | including function literals and interface methods |
| named results | |
| method receivers | |
| range keys and values | |
| struct fields | |

## What it allows

The list is closed. Every entry is a name that means the same thing
everywhere it appears, so a reader never has to trace it back.

1. `_`, the blank name.
2. The counter of a three-clause `for` loop: `for i := 0; i < n; i++`.
3. The **key** of a `range`, when the key is an index: over a slice, an array,
   a pointer to an array, a string or an integer. A map key is data, not an
   index, so it needs a name; a channel and an iterator function have no index
   either.
4. `ok` in the comma-ok idiom as the Go spec defines it: a map index, a type
   assertion, or a channel receive. A function that happens to return a `bool`
   is not one of those: there the second result means something of its own
   and has to say it.
5. `t *testing.T`, `b *testing.B` and `f *testing.F`, in `_test.go` files
   only. These three are universal in Go and spelling them out would read
   worse. `testing.TB` is not on the list.

A range **value** is never allowed. That is the case the check exists for.

## What it leaves alone

Names that are not names for values: type parameters (`func F[T any]`),
function names, type names, method names, labels and import aliases. The
generic API of this repo is built on single-letter type parameters (ADR-0005),
and a type parameter is read next to its constraint, not traced back through
a function body.

## Struct fields: reported, with no exceptions

Struct fields are in. A field name travels further from its declaration than
any local does: it is read at every call site, in every other package, and
`record.v` tells the reader nothing that `record.weight` would not.

The two fields with a defensible claim to stay short are `mu` for a mutex and
`ID`. Neither is carved out, because a carve-out list that grows one entry at
a time is the thing this check exists to stop. If the owner wants them, one
line in `allowed.go` adds them, and the reason gets written down there.

## How it decides whether a range key is an index

With `go/types`, best effort. Type checking answers exactly one question for
this check: is the thing being ranged over a map, or something that numbers
its items? Imports are stubbed out rather than resolved, which keeps a whole
run under a second and keeps a half-written neighbouring package from failing
it.

When the type cannot be resolved the check **allows** the name. A type-check
hiccup can therefore only report less, never report something wrong. The cost
is that a range over a map whose type comes from another package may slip
through.

## The gate and the ratchet

The repo did not start clean, so the check is a ratchet rather than a wall.

`baseline.txt` holds one line per package: its import path and how many short
names it still declares. `make names-check` fails when a package goes above
its line, and when a package with no line declares any at all. New code
therefore holds the rule from day one, while old code stays as it is until
someone gets to it.

`make names-baseline` rewrites the file from the current counts. It refuses
when any count went up, so the baseline can only ever record progress; the
one exception is the first write, which has nothing to compare against and
seeds what it finds. A package that reaches zero loses its line and can never
get one back.

`examples/` is never in the baseline, at any count. Examples are the first
code a new reader opens, so they are the house style or they are nothing. To
put another folder under the same rule, add it to `zeroTolerance` in
`baseline.go`.

## Tests

`testdata/allowed/` holds every name the check must stay silent about, and
`testdata/violations/` holds one example of each kind it must report, with a
`// want:` comment on each line that names the finding. The test compares both
ways, so an unreported line and an unexpected report both fail.
