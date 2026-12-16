// Command uxwalk walks a person through the workspace editor in a real
// browser and photographs every step.
//
// It is the proof for the editor slice: it starts the dashboard against a
// real project folder, drives a headless Chromium through the DevTools
// protocol with real clicks, drags and keystrokes, saves a screenshot per
// step, then loads the SQL the editor wrote with sqlproject.LoadDir, runs
// it with the engine, and checks the rows that come out.
//
//	go run ./internal/tools/uxwalk -out <folder>
//
// Everything it needs is the standard library and this repository.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/internal/tools/cdp"
	"github.com/uhstray-io/stream/server"
	"github.com/uhstray-io/stream/sqlproject"
)

func main() {
	out := flag.String("out", "ux-shots", "where the screenshots go")
	project := flag.String("project", "ux-demo", "the project folder the editor edits")
	address := flag.String("addr", "127.0.0.1:8094", "the dashboard address (8080 is the owner's, 8081 the dashboard's)")
	devtools := flag.Int("devtools", 9335, "the browser's DevTools port")
	profile := flag.String("profile", "", "the browser profile folder (default: <out>/../ux-profile)")
	headful := flag.Bool("headful", false, "show the browser window")
	browserPath := flag.String("browser", "", "the browser to run (default: the first Edge or Chrome found)")
	flag.Parse()

	if *profile == "" {
		*profile = filepath.Join(filepath.Dir(*out), "ux-profile")
	}
	if err := run(*out, *project, *address, *devtools, *profile, *headful, *browserPath); err != nil {
		log.Fatal(err)
	}
}

// shot is one photographed step.
type shot struct {
	file string
	what string
}

type walk struct {
	browser *cdp.Browser
	out     string
	shots   []shot
	base    string
	// checks are the facts about the page the walk asserted, in order,
	// each one true when it was checked.
	checks []string
}

func run(out, project, address string, devtools int, profile string, headful bool, browserPath string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()

	projectDir, err := filepath.Abs(project)
	if err != nil {
		return err
	}
	if err := writeLanding(projectDir); err != nil {
		return err
	}
	lake := filepath.Join(projectDir, "_lake")

	// The dashboard, against the real project folder. The HTTP server is
	// this program's own, because Server.Run returns as soon as its
	// scheduler has nothing to schedule, and a project with no pipelines
	// written yet is exactly that case.
	dashboard := server.New(
		server.Address(address),
		server.Storage(lake),
		server.Checkpoints(filepath.Join(lake, "_checkpoints")),
		server.Project(projectDir),
		server.Dashboard(),
	)
	serviceCtx, stopService := context.WithCancel(ctx)
	defer stopService()
	go func() {
		if err := dashboard.RunService(serviceCtx); err != nil && serviceCtx.Err() == nil {
			fmt.Printf("the dashboard's service stopped: %v\n", err)
		}
	}()
	listening := &http.Server{Addr: address, Handler: dashboard.Handler()}
	go func() {
		if err := listening.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Printf("the dashboard stopped: %v\n", err)
		}
	}()
	defer listening.Close()
	if err := waitForServer(ctx, "http://"+address+"/api/editor/catalog"); err != nil {
		return err
	}
	fmt.Printf("dashboard on http://%s/ against %s\n", address, projectDir)

	browser, err := cdp.Start(ctx, cdp.Options{
		Binary: browserPath, Profile: profile, Port: devtools,
		Width: 1680, Height: 1020, Headful: headful,
	})
	if err != nil {
		return err
	}
	defer browser.Close()

	walker := &walk{browser: browser, out: out, base: "http://" + address}
	if err := walker.steps(projectDir); err != nil {
		walker.capture("99-failed", "the walkthrough stopped here")
		for _, complaint := range browser.Complaints() {
			fmt.Printf("  the page complained: %s\n", complaint)
		}
		var state string
		_ = browser.Eval(`JSON.stringify({
		  nodes: document.querySelectorAll('.ed-node').length,
		  fields: document.querySelectorAll('.ed-panel .field').length,
		  panel: (document.querySelector('.ed-panel')||{}).className,
		  health: (document.querySelector('#ed-health')||{}).textContent,
		  why: (document.querySelector('#ed-health')||{}).title,
		  status: (document.querySelector('#ed-status')||{}).textContent,
		  focus: document.activeElement ? document.activeElement.tagName + '.' + (document.activeElement.getAttribute('class') || '') : null,
		  edges: document.querySelectorAll('.ed-edge').length,
		})`, &state)
		fmt.Printf("  the page was: %s\n", state)
		walker.writeIndex(projectDir, err)
		return err
	}

	// The last check is not in the browser at all: the SQL the editor
	// wrote has to load and run.
	report, err := runSaved(ctx, projectDir, lake)
	if err != nil {
		walker.writeIndex(projectDir, err)
		return err
	}
	fmt.Print(report)
	if err := walker.writeIndex(projectDir, nil); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(out, "engine-run.txt"), []byte(report), 0o644); err != nil {
		return err
	}
	fmt.Printf("\n%d screenshots in %s\n", len(walker.shots), out)
	return nil
}

// ---- the walk ----

const canvasSelector = "#ed-canvas"

func (walker *walk) steps(projectDir string) error {
	landing := filepath.ToSlash(filepath.Join(projectDir, "landing", "orders"))

	if err := walker.browser.Navigate(walker.base + "/#/editor"); err != nil {
		return err
	}
	if err := walker.browser.WaitFor("document.querySelector('#ed-new-name')", 30*time.Second); err != nil {
		return err
	}
	walker.capture("01-front-door", "The Editor opens on the project: what is already there, and a box to name something new. Nothing yet, so the list says so.")

	if err := walker.browser.ClickOn("#ed-new-name"); err != nil {
		return err
	}
	if err := walker.browser.Type("shop"); err != nil {
		return err
	}
	if err := walker.browser.ClickOn("#ed-new-btn"); err != nil {
		return err
	}
	if err := walker.waitReady(); err != nil {
		return err
	}
	walker.capture("02-empty-canvas", "Opens the Editor on a new pipeline called shop. The palette on the left is every step the engine can run; the canvas is empty.")

	// ---- a source --------------------------------------------------
	if err := walker.dragTool("read_files", 0.28, 0.30); err != nil {
		return err
	}
	walker.capture("03-dropped-read-files", "Drags \"Read files\" out of the palette and drops it on the canvas. The step is picked, and the panel on the right asks for the one thing it needs.")

	if err := walker.browseToLanding(landing); err != nil {
		return err
	}
	walker.capture("04-source-columns", "\"Use this folder\" puts the whole path in the field. Within a few milliseconds the planner has read the files and the panel lists the columns that come out, with their types. The step shows \"5 columns\".")

	if err := walker.browser.ClickOn("#ed-preview-btn"); err != nil {
		return err
	}
	if err := walker.browser.WaitFor("document.querySelector('#ed-rows table')", 20*time.Second); err != nil {
		return err
	}
	walker.capture("05-preview-source", "\"Show rows\" reads a bounded sample through the real engine and shows the rows. Nothing is written anywhere.")

	// ---- a filter, with autocomplete -------------------------------
	if err := walker.dragTool("filter", 0.50, 0.30); err != nil {
		return err
	}
	walker.capture("06-filter-auto-connected", "Drops a Filter. It wires itself to the step that was picked, so connecting up is not a second gesture. It is marked unfinished because its condition is empty.")

	if err := walker.focusField("condition"); err != nil {
		return err
	}
	if err := walker.browser.Type("amo"); err != nil {
		return err
	}
	if err := walker.browser.WaitFor("document.querySelector('.typeahead-item')", 5*time.Second); err != nil {
		return err
	}
	walker.capture("07-autocomplete", "Typing \"amo\" in the condition offers the columns that actually reach this step, with their types, and the planner's own scalar functions.")

	if err := walker.browser.Key("Enter", 0); err != nil {
		return err
	}
	if err := walker.browser.Type(" > 500"); err != nil {
		return err
	}
	if err := walker.waitValidated(); err != nil {
		return err
	}
	walker.capture("08-condition-typed", "Enter accepts \"amount\"; the rest is typed. The field says the condition works out to a boolean, and the step turns green.")

	// ---- a computed column, with a deliberate mistake ---------------
	if err := walker.dragTool("with_column", 0.72, 0.30); err != nil {
		return err
	}
	if err := walker.setField("name", "amount_usd"); err != nil {
		return err
	}
	if err := walker.check("a computed column's expression is labelled \"Computed as\"",
		"document.querySelector('.ed-panel [data-field=\"expression\"] label').textContent === 'Computed as *'"); err != nil {
		return err
	}
	if err := walker.setField("expression", "amount * raet"); err != nil {
		return err
	}
	if err := walker.waitProblem(); err != nil {
		return err
	}
	walker.capture("09-wrong-column", "A column name is typed wrong on purpose. The planner's own message comes back pointed at the exact characters, with the name it meant and a button that puts it there.")

	if err := walker.browser.ClickOn(".ed-fix"); err != nil {
		return err
	}
	if err := walker.waitValidated(); err != nil {
		return err
	}
	walker.capture("10-fixed", "One click on \"Use rate\" fixes it. The field now says the expression is a float.")

	// ---- an aggregate ----------------------------------------------
	if err := walker.dragTool("aggregate", 0.40, 0.62); err != nil {
		return err
	}
	if err := walker.setField("keys", "country"); err != nil {
		return err
	}
	if err := walker.completeAfterBracket(); err != nil {
		return err
	}
	if err := walker.waitValidated(); err != nil {
		return err
	}
	walker.capture("11-aggregate", "Groups by country and totals the converted amount. The columns out are the group key and the totals, typed.")

	if err := walker.browser.ClickOn("#ed-preview-btn"); err != nil {
		return err
	}
	if err := walker.browser.WaitFor("document.querySelector('#ed-rows table')", 20*time.Second); err != nil {
		return err
	}
	if err := walker.check("the rows panel names the step it shows",
		"document.querySelector('#ed-rows .insp-step').textContent === 'Group and total: by country'"); err != nil {
		return err
	}
	walker.capture("12-preview-aggregate", "The same \"Show rows\" at the aggregate, over the same bounded sample. The panel is headed with the step it shows, \"Group and total: by country\", and says what the sample was, so a total over a sample is never read as the whole answer.")

	// ---- an output table -------------------------------------------
	if err := walker.dragTool("materialized_view", 0.66, 0.62); err != nil {
		return err
	}
	if err := walker.setField("name", "gold_by_country"); err != nil {
		return err
	}
	if err := walker.waitValidated(); err != nil {
		return err
	}
	walker.capture("13-complete", "A materialized view finishes the pipeline. Every step checks out.")

	if err := walker.joinHint(); err != nil {
		return err
	}

	if err := walker.browser.ClickOn("#ed-tidy-btn"); err != nil {
		return err
	}
	if err := walker.waitValidated(); err != nil {
		return err
	}
	walker.capture("14-tidied", "A pipeline built by dragging lands wherever the hand went. Tidy lays it out in the order rows flow through it, and Ctrl+Z puts it back.")

	if err := walker.browser.ClickOn("#ed-tab-sql"); err != nil {
		return err
	}
	walker.capture("15-the-sql", "The SQL tab shows what the picture means, live. This is the text that will be written to disk.")

	if err := walker.foldPanels(); err != nil {
		return err
	}

	// ---- the keyboard ----------------------------------------------
	if err := walker.browser.ClickOn(canvasSelector); err != nil {
		return err
	}
	if err := walker.browser.Key("Tab", 0); err != nil {
		return err
	}
	if err := walker.browser.Key("Tab", 0); err != nil {
		return err
	}
	if err := walker.browser.Key("Enter", 0); err != nil {
		return err
	}
	walker.capture("16-keyboard", "Tab walks the pipeline in the order rows flow through it and Enter opens the panel with the first field focused, so the whole editor works without a pointer.")

	if err := walker.deleteMiddle(); err != nil {
		return err
	}

	// ---- one mistake, not a cascade --------------------------------
	if err := walker.breakFilter(); err != nil {
		return err
	}
	walker.capture("17-one-root-cause", "A column is misspelled in the filter. Only the filter is marked wrong; every step after it says it is waiting for an earlier step rather than turning red too.")

	if err := walker.undoBreak(); err != nil {
		return err
	}
	walker.capture("18-undone", "Ctrl+Z puts the condition back and everything checks out again.")

	// ---- saving ----------------------------------------------------
	if err := walker.browser.ClickOn("#ed-save-btn"); err != nil {
		return err
	}
	if err := walker.browser.WaitFor("/Saved to/.test(document.querySelector('#ed-status').textContent)", 20*time.Second); err != nil {
		return err
	}
	if err := walker.check("the save message gives the path inside the project",
		"document.querySelector('#ed-status').textContent === 'Saved to shop/shop.sql'"); err != nil {
		return err
	}
	walker.capture("19-saved", "Save writes the pipeline as SQL into the project folder, in the layout `stream run` and sqlproject.LoadDir expect. The message says where from the project folder: \"Saved to shop/shop.sql\".")

	// ---- loading it back -------------------------------------------
	// A reload, not a navigation: the address has not changed, so only a
	// reload proves the canvas was drawn from the saved SQL.
	if err := walker.browser.Reload(); err != nil {
		return err
	}
	if err := walker.waitReady(); err != nil {
		return err
	}
	if err := walker.waitValidated(); err != nil {
		return err
	}
	walker.capture("20-loaded-from-sql", "A fresh load reads the saved SQL back into the canvas: the same five steps, in the same places, all checking out.")

	if err := walker.browser.Navigate(walker.base + "/#/editor"); err != nil {
		return err
	}
	if err := walker.browser.WaitFor("document.querySelector('.ed-index-item')", 20*time.Second); err != nil {
		return err
	}
	walker.capture("21-in-the-project", "Back at the front door, the pipeline is in the project's list, because it is a folder of SQL on disk like any other.")

	if err := walker.openByTypeahead(); err != nil {
		return err
	}
	return walker.styleGuide()
}

// ---- the polish, one fix at a time ----

// browseToLanding picks the source's folder with the folder browser:
// Browse, then landing, then orders, then Use this folder.
func (walker *walk) browseToLanding(landing string) error {
	if err := walker.browser.ClickOn("#ed-browse-btn"); err != nil {
		return err
	}
	if err := walker.browser.WaitFor(`document.querySelector('.ed-folder-item[data-path="landing"]')`, 10*time.Second); err != nil {
		return err
	}
	walker.capture("04a-folder-browser", "The folder field has a Browse button. It opens the project's folders under the field, so the folder is picked rather than typed out.")
	if err := walker.browser.ClickOn(`.ed-folder-item[data-path="landing"]`); err != nil {
		return err
	}
	if err := walker.browser.WaitFor(`document.querySelector('.ed-folder-item[data-path="landing/orders"]')`, 10*time.Second); err != nil {
		return err
	}
	if err := walker.browser.ClickOn(`.ed-folder-item[data-path="landing/orders"]`); err != nil {
		return err
	}
	if err := walker.browser.WaitFor(`/2 files here/.test((document.querySelector('.ed-folder-foot')||{}).textContent||'')`, 10*time.Second); err != nil {
		return err
	}
	walker.capture("04b-folder-orders", "Into landing, then orders: the browser counts the JSON and CSV files in each folder, so the one the files land in is easy to see.")
	if err := walker.browser.ClickOn("#ed-folder-use"); err != nil {
		return err
	}
	if err := walker.waitValidated(); err != nil {
		return err
	}
	return walker.check("Use this folder put the landing folder in the field",
		`document.querySelector('.ed-panel [data-field="folder"] input').value === `+quoteJS(landing))
}

// completeAfterBracket types the totals up to "sum(" and checks that the
// list opens there, offering the columns, before typing the rest.
func (walker *walk) completeAfterBracket() error {
	if err := walker.focusField("aggregates"); err != nil {
		return err
	}
	if err := walker.browser.Key("a", 2); err != nil { // Ctrl+A
		return err
	}
	if err := walker.browser.Key("Delete", 0); err != nil {
		return err
	}
	if err := walker.browser.Type("count(*) AS orders, sum("); err != nil {
		return err
	}
	if err := walker.browser.WaitFor(`document.querySelector('.ed-panel [data-field="aggregates"] .typeahead-item[data-value="amount_usd"]')`, 5*time.Second); err != nil {
		return err
	}
	walker.capture("11a-complete-after-bracket", "Right after \"sum(\" the list opens with nothing more typed, offering the columns that reach the step: an argument goes there.")
	if err := walker.browser.Type("amount_usd) AS total"); err != nil {
		return err
	}
	return walker.browser.Key("Escape", 0)
}

// joinHint drops a join wired to the source and checks that it says
// where the second input goes, then deletes it again.
func (walker *walk) joinHint() error {
	if err := walker.selectKind("read_files"); err != nil {
		return err
	}
	if err := walker.dragTool("join", 0.30, 0.86); err != nil {
		return err
	}
	if err := walker.browser.WaitFor(`document.querySelector('.ed-input-open[data-port="right"] .ed-input-hint')`, 10*time.Second); err != nil {
		return err
	}
	if err := walker.check("the join's open right port is labelled and drawn open on the canvas",
		`!!document.querySelector('.ed-node[data-kind="join"] .ed-port-open[data-port="right"]') &&
		 !document.querySelector('.ed-node[data-kind="join"] .ed-port-open[data-port="left"]') &&
		 document.querySelector('.ed-node[data-kind="join"] .ed-port-label[data-port="right"]').textContent === 'Right'`); err != nil {
		return err
	}
	walker.capture("13a-join-second-input", "A join dropped next to the source wires its left input. Its ports are named beside them, the open right one is dashed, and the panel says where to drag the second input's line.")
	if err := walker.browser.ClickOn("#ed-delete-btn"); err != nil {
		return err
	}
	return walker.waitValidated()
}

// foldPanels folds the palette, the step's panel and the SQL and rows,
// checks the canvas took the room, and unfolds them again.
func (walker *walk) foldPanels() error {
	var before float64
	if err := walker.browser.Eval(`document.querySelector('`+canvasSelector+`').getBoundingClientRect().width`, &before); err != nil {
		return err
	}
	for _, name := range []string{"palette", "panel", "bottom"} {
		if err := walker.browser.ClickOn("#ed-toggle-" + name); err != nil {
			return err
		}
	}
	if err := walker.browser.WaitFor(`document.querySelector('.ed-page.ed-folded-palette.ed-folded-panel.ed-folded-bottom')`, 5*time.Second); err != nil {
		return err
	}
	if err := walker.check("folding the side panels gives the canvas their width",
		fmt.Sprintf(`document.querySelector('%s').getBoundingClientRect().width > %f + 400`, canvasSelector, before)); err != nil {
		return err
	}
	if err := walker.browser.ClickOn("#ed-fit-btn"); err != nil {
		return err
	}
	walker.capture("15a-panels-folded", "The palette, the step's panel and the SQL below each fold away with the button in their corner, and the canvas takes the room. The editor remembers which are folded.")
	for _, name := range []string{"palette", "panel", "bottom"} {
		if err := walker.browser.ClickOn("#ed-toggle-" + name); err != nil {
			return err
		}
	}
	return walker.browser.WaitFor(`!document.querySelector('.ed-page.ed-folded-palette, .ed-page.ed-folded-panel, .ed-page.ed-folded-bottom')`, 5*time.Second)
}

// deleteMiddle deletes the filter, the step between the source and the
// computed column, and checks the chain is still whole; Ctrl+Z puts the
// filter back.
func (walker *walk) deleteMiddle() error {
	if err := walker.selectKind("filter"); err != nil {
		return err
	}
	if err := walker.browser.Key("Delete", 0); err != nil {
		return err
	}
	if err := walker.waitValidated(); err != nil {
		return err
	}
	if err := walker.check("deleting the middle step left 3 connections and 4 steps that all check out",
		`document.querySelectorAll('.ed-edge:not(.ed-edge-pending)').length === 3 &&
		 document.querySelectorAll('.ed-node').length === 4 && !document.querySelector('.ed-node[data-kind="filter"]')`); err != nil {
		return err
	}
	walker.capture("16a-deleted-middle", "Deleting the filter, which sat between the source and the computed column, joins the two: the pipeline stays one chain and still checks out.")
	if err := walker.browser.Key("z", 2); err != nil { // Ctrl+Z
		return err
	}
	if err := walker.browser.WaitFor(`document.querySelector('.ed-node[data-kind="filter"]') && document.querySelectorAll('.ed-edge:not(.ed-edge-pending)').length === 4`, 10*time.Second); err != nil {
		return err
	}
	return walker.waitValidated()
}

// openByTypeahead types the start of the pipeline's name at the front
// door and opens it from the typeahead.
func (walker *walk) openByTypeahead() error {
	if err := walker.browser.ClickOn("#ed-new-name"); err != nil {
		return err
	}
	if err := walker.browser.Type("sh"); err != nil {
		return err
	}
	if err := walker.browser.WaitFor(`document.querySelector('.typeahead-item[data-value="shop"]')`, 5*time.Second); err != nil {
		return err
	}
	walker.capture("22-typeahead-front-door", "The name box is a typeahead from the design system: typing the start of a pipeline that is already in the project offers it.")
	if err := walker.browser.Key("Enter", 0); err != nil {
		return err
	}
	if err := walker.waitReady(); err != nil {
		return err
	}
	return walker.check("Enter on the suggestion opened the shop canvas", `location.hash === '#/editor/shop'`)
}

// styleGuide shows the typeahead and the segmented control in the style
// guide, and checks that every option of every segmented control on the
// page and on the metrics page has a title of its own.
func (walker *walk) styleGuide() error {
	if err := walker.browser.Navigate(walker.base + "/#/styleguide?s=components"); err != nil {
		return err
	}
	if err := walker.browser.WaitFor("document.querySelector('#sg-typeahead-table')", 20*time.Second); err != nil {
		return err
	}
	if err := walker.browser.Eval(`document.querySelector('#sg-typeahead-table').scrollIntoView({block: 'center'})`, nil); err != nil {
		return err
	}
	if err := walker.browser.ClickOn("#sg-typeahead-table"); err != nil {
		return err
	}
	if err := walker.browser.Type("ord"); err != nil {
		return err
	}
	if err := walker.browser.WaitFor(`document.querySelectorAll('.typeahead-item').length === 3`, 5*time.Second); err != nil {
		return err
	}
	walker.capture("23-styleguide-typeahead", "The typeahead in the style guide: a whole value from a list (\"ord\" offers three tables) and a word inside an expression, with its keyboard and its roles written beside it.")
	const titled = `(() => { const groups = [...document.querySelectorAll('.seg')];
	  return groups.length > 0 && groups.every((group) => { const titles = [...group.querySelectorAll('button')].map((button) => button.title);
	    return titles.every(Boolean) && new Set(titles).size === titles.length; }); })()`
	if err := walker.check("every option of the style guide's segmented control has its own title", titled); err != nil {
		return err
	}
	if err := walker.browser.Eval(`document.querySelector('.seg').scrollIntoView({block: 'center'})`, nil); err != nil {
		return err
	}
	walker.capture("24-styleguide-segmented", "segmented() takes { id, label, title } for each option, so a one-word option such as \"1h\" says what picking it shows.")
	if err := walker.browser.Navigate(walker.base + "/#/metrics"); err != nil {
		return err
	}
	if err := walker.browser.WaitFor("document.querySelector('.seg button')", 20*time.Second); err != nil {
		return err
	}
	return walker.check("every option of the metrics page's range picker has its own title", titled)
}

// check asserts a fact about the page and records it.
func (walker *walk) check(fact, expression string) error {
	var holds bool
	if err := walker.browser.Eval("!!("+expression+")", &holds); err != nil {
		return err
	}
	if !holds {
		return fmt.Errorf("uxwalk: not so: %s", fact)
	}
	walker.checks = append(walker.checks, fact)
	fmt.Printf("  checked: %s\n", fact)
	return nil
}

// ---- the small moves the steps are made of ----

func (walker *walk) waitReady() error {
	return walker.browser.WaitFor("document.querySelector('"+canvasSelector+" svg') && document.querySelector('.ed-tool')", 30*time.Second)
}

// waitValidated waits for a round trip to the validator to finish with
// nothing wrong.
func (walker *walk) waitValidated() error {
	return walker.browser.WaitFor(
		"document.querySelector('#ed-health') && /check out/.test(document.querySelector('#ed-health').textContent)",
		20*time.Second)
}

func (walker *walk) waitProblem() error {
	return walker.browser.WaitFor("document.querySelector('.ed-problem.ed-error .ed-span u')", 20*time.Second)
}

// dragTool drags a palette tool onto the canvas, at a fraction of the
// canvas's width and height.
func (walker *walk) dragTool(kind string, acrossShare, downShare float64) error {
	fromX, fromY, err := walker.browser.Center(".ed-tool[data-kind=\"" + kind + "\"]")
	if err != nil {
		return err
	}
	var box struct{ Left, Top, Width, Height float64 }
	if err := walker.browser.Eval(`(() => { const r = document.querySelector('`+canvasSelector+`').getBoundingClientRect();
	   return {left: r.x, top: r.y, width: r.width, height: r.height}; })()`, &box); err != nil {
		return err
	}
	toX := box.Left + box.Width*acrossShare
	toY := box.Top + box.Height*downShare
	if err := walker.browser.Drag(fromX, fromY, toX, toY, 12); err != nil {
		return err
	}
	return walker.browser.WaitFor("document.querySelector('.ed-panel .field')", 10*time.Second)
}

// focusField clicks a field of the panel and selects what is in it.
func (walker *walk) focusField(name string) error {
	selector := ".ed-panel [data-field=\"" + name + "\"] input, .ed-panel [data-field=\"" + name + "\"] select"
	if err := walker.browser.WaitFor("document.querySelector("+quoteJS(selector)+")", 10*time.Second); err != nil {
		return err
	}
	return walker.browser.Eval(`(() => { const el = document.querySelector(`+quoteJS(selector)+`);
	   el.focus(); el.setSelectionRange && el.setSelectionRange(el.value.length, el.value.length); })()`, nil)
}

// setField types a value into a field the way a person does: click it,
// clear it, type. It types with real key events so that every keystroke
// reaches the page.
func (walker *walk) setField(name, value string) error {
	if err := walker.focusField(name); err != nil {
		return err
	}
	if err := walker.browser.Key("a", 2); err != nil { // Ctrl+A
		return err
	}
	if err := walker.browser.Key("Delete", 0); err != nil {
		return err
	}
	if err := walker.browser.Type(value); err != nil {
		return err
	}
	// A completion list may be open over the next control; Escape puts it
	// away without changing what was typed.
	return walker.browser.Key("Escape", 0)
}

// breakFilter misspells the filter's column, through the panel.
func (walker *walk) breakFilter() error {
	if err := walker.selectKind("filter"); err != nil {
		return err
	}
	if err := walker.setField("condition", "amuont > 500"); err != nil {
		return err
	}
	return walker.waitProblem()
}

func (walker *walk) undoBreak() error {
	if err := walker.browser.ClickOn(canvasSelector); err != nil {
		return err
	}
	for attempt := 0; attempt < 6; attempt++ {
		if err := walker.browser.Key("z", 2); err != nil { // Ctrl+Z
			return err
		}
		time.Sleep(250 * time.Millisecond)
		var healthy bool
		_ = walker.browser.Eval("/check out/.test((document.querySelector('#ed-health')||{}).textContent||'')", &healthy)
		if healthy {
			return nil
		}
	}
	return walker.waitValidated()
}

// selectKind clicks the step of a kind on the canvas.
func (walker *walk) selectKind(kind string) error {
	var box struct {
		Left, Top, Width, Height float64
		Found                    bool
	}
	expression := `(() => {
	  const step = document.querySelector('.ed-node[data-kind=` + quoteJS(kind) + `]');
	  if (!step) return {found: false};
	  const area = step.getBoundingClientRect();
	  return {left: area.x, top: area.y, width: area.width, height: area.height, found: true};
	})()`
	if err := walker.browser.Eval(expression, &box); err != nil {
		return err
	}
	if !box.Found {
		return fmt.Errorf("uxwalk: no %s step on the canvas", kind)
	}
	return walker.browser.Click(box.Left+box.Width/2, box.Top+16)
}

func quoteJS(text string) string {
	encoded, _ := json.Marshal(text)
	return string(encoded)
}

// capture photographs the page and records what the person is doing.
func (walker *walk) capture(name, what string) {
	time.Sleep(260 * time.Millisecond) // let the last paint land
	for _, complaint := range walker.browser.Complaints() {
		fmt.Printf("  the page complained before %s: %s\n", name, complaint)
	}
	file := name + ".png"
	if err := walker.browser.Screenshot(filepath.Join(walker.out, file)); err != nil {
		fmt.Printf("  screenshot %s failed: %v\n", file, err)
		return
	}
	walker.shots = append(walker.shots, shot{file: file, what: what})
	fmt.Printf("  %s  %s\n", file, what)
}

func (walker *walk) writeIndex(projectDir string, failure error) error {
	var text strings.Builder
	text.WriteString("# The workspace editor, step by step\n\n")
	text.WriteString("A real browser, driven through the DevTools protocol, building a pipeline\n")
	text.WriteString("from an empty canvas over a folder of JSON orders. Every step is checked by\n")
	text.WriteString("the real planner; the last two steps write the SQL and read it back.\n\n")
	fmt.Fprintf(&text, "Project folder: `%s`\n\n", filepath.ToSlash(projectDir))
	for _, taken := range walker.shots {
		fmt.Fprintf(&text, "- **%s** — %s\n", taken.file, taken.what)
	}
	if len(walker.checks) > 0 {
		text.WriteString("\nChecked on the page:\n\n")
		for _, fact := range walker.checks {
			fmt.Fprintf(&text, "- %s\n", fact)
		}
	}
	if failure != nil {
		fmt.Fprintf(&text, "\nThe walkthrough stopped: %v\n", failure)
	}
	if err := os.MkdirAll(walker.out, 0o755); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(walker.out, "index.md"), []byte(text.String()), 0o644)
}

// ---- the project, and the engine ----

func writeLanding(projectDir string) error {
	folder := filepath.Join(projectDir, "landing", "orders")
	if err := os.MkdirAll(folder, 0o755); err != nil {
		return err
	}
	files := map[string]string{
		"2026-12-09.json": `{"id":1,"country":"Norway","customer":"Ada","amount":920,"rate":0.094}
{"id":2,"country":"Sweden","customer":"Bo","amount":180,"rate":0.091}
{"id":3,"country":"Norway","customer":"Cleo","amount":640,"rate":0.094}
{"id":4,"country":"Denmark","customer":"Dag","amount":1510,"rate":0.14}
`,
		"2026-12-10.json": `{"id":5,"country":"Norway","customer":"Eir","amount":210,"rate":0.094}
{"id":6,"country":"Denmark","customer":"Finn","amount":770,"rate":0.14}
{"id":7,"country":"Sweden","customer":"Gro","amount":2400,"rate":0.091}
{"id":8,"country":"Norway","customer":"Hal","amount":505,"rate":0.094}
`,
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(folder, name), []byte(body), 0o644); err != nil {
			return err
		}
	}
	return nil
}

// runSaved loads the SQL the editor wrote and runs it, which is the only
// check that matters in the end: the editor's output is a project the
// engine runs.
func runSaved(ctx context.Context, projectDir, lake string) (string, error) {
	var text strings.Builder
	saved := filepath.Join(projectDir, "shop", "shop.sql")
	body, err := os.ReadFile(saved)
	if err != nil {
		return "", fmt.Errorf("the editor saved nothing: %w", err)
	}
	fmt.Fprintf(&text, "The editor wrote %s:\n\n%s\n", filepath.ToSlash(saved), body)

	pipelines, err := sqlproject.LoadDir(projectDir, stream.Storage(lake))
	if err != nil {
		return "", fmt.Errorf("sqlproject.LoadDir refused the saved SQL: %w", err)
	}
	fmt.Fprintf(&text, "sqlproject.LoadDir loaded %d pipeline(s).\n", len(pipelines))

	running := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
	for _, pipeline := range pipelines {
		if err := running.Add(pipeline, engine.Triggered()); err != nil {
			return "", err
		}
	}
	if err := running.Run(ctx); err != nil {
		return "", fmt.Errorf("the engine refused the saved pipeline: %w", err)
	}
	for _, pipeline := range pipelines {
		logical, err := pipeline.Plan()
		if err != nil {
			return "", err
		}
		for _, table := range logical.Tables {
			snapshot, err := stream.ReadSnapshot(ctx, pipeline.TableLocation(table.Name))
			if err != nil {
				return "", err
			}
			lines := snapshot.Lines()
			sort.Strings(lines)
			fmt.Fprintf(&text, "\n%s.%s has %d rows:\n", pipeline.Name(), table.Name, len(lines))
			for _, line := range lines {
				fmt.Fprintf(&text, "  %s\n", line)
			}
			if len(lines) == 0 {
				return "", fmt.Errorf("table %s came out empty", table.Name)
			}
		}
	}
	return text.String(), nil
}

func waitForServer(ctx context.Context, probe string) error {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		response, err := http.Get(probe)
		if err == nil {
			response.Body.Close()
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("uxwalk: the dashboard never answered %s", probe)
}
