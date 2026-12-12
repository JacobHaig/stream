// The one renderer behind every wireframe screen.
//
// It takes a scenario from scenarios.js and builds the whole workspace: run
// bar, rail, stage (canvas, SQL or runs), run timeline, data panel,
// inspector and any overlay sheet. Nothing here fetches anything; these are
// wireframes.

import { SCENARIOS, ORDER, SHOP_PIPELINES } from "./scenarios.js";

// ---------------------------------------------------------------- dom ----

function element(tag, attrs, ...children) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(attrs || {})) {
    if (value === null || value === undefined || value === false) continue;
    if (key === "class") node.className = Array.isArray(value) ? value.filter(Boolean).join(" ") : value;
    else if (key === "html") node.innerHTML = value;
    else if (key === "style") Object.assign(node.style, value);
    else if (key.startsWith("on")) node.addEventListener(key.slice(2), value);
    else node.setAttribute(key, value);
  }
  for (const child of children.flat()) {
    if (child === null || child === undefined || child === false) continue;
    node.append(child.nodeType ? child : document.createTextNode(String(child)));
  }
  return node;
}

function svgElement(tag, attrs) {
  const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [key, value] of Object.entries(attrs || {})) node.setAttribute(key, value);
  return node;
}

// Markup in scenario text is limited to <b> and <hl>, both written by us.
function richText(text) {
  return (text || "").replace(/<hl>/g, '<span class="hl">').replace(/<\/hl>/g, "</span>");
}

function goTo(screen) {
  location.search = "?screen=" + screen;
}

// ------------------------------------------------------------- run bar ----

function renderRunBar(scenario) {
  const buttons = (scenario.runbar.buttons || []).map((button) =>
    element("button", { class: ["btn", button.kind].filter(Boolean).join(" "), disabled: button.disabled }, button.label));
  return element("div", { class: "runbar" },
    element("div", { class: "crumb" }, "shop ", element("span", { class: "dim" }, "/ "), scenario.pipeline),
    element("span", { class: "state " + scenario.runbar.state }, scenario.runbar.label),
    element("span", { class: "why" }, scenario.runbar.why),
    scenario.runbar.lag ? element("span", { class: "why", style: { color: "var(--waiting)" } }, scenario.runbar.lag) : null,
    element("div", { class: "grow" }),
    ...buttons);
}

// ---------------------------------------------------------------- rail ----

function renderRail(scenario) {
  const rail = element("aside", { class: "rail" });
  rail.append(element("h3", {}, "Workspace"));
  for (const page of ["Pipelines", "Catalog", "Runs", "Event log"]) {
    rail.append(element("div", { class: "item" }, element("span", { class: "dot" }), page));
  }
  rail.append(element("h3", {}, "Pipelines"));
  for (const pipeline of SHOP_PIPELINES) {
    const failing = scenario.banner && pipeline.name === scenario.pipeline;
    rail.append(element("div", { class: ["item", pipeline.name === scenario.pipeline ? "on" : ""].join(" ") },
      element("span", { class: "dot", style: { background: failing ? "var(--failed)" : "var(--ok)" } }),
      pipeline.name,
      failing ? element("span", { class: "count bad" }, "1") : null));
  }
  rail.append(element("h3", {}, "Screens"));
  for (const screen of ORDER) {
    rail.append(element("div", {
      class: ["item", screen === currentScreen() ? "on" : ""].join(" "),
      onclick: () => goTo(screen),
    }, element("span", { class: "dot", style: { background: "var(--faint)" } }), screen));
  }
  return rail;
}

// -------------------------------------------------------------- canvas ----

function renderCanvas(scenario) {
  const canvas = element("div", { class: "canvas" });
  const sheet = element("div", { class: "sheetwrap" });
  const lines = svgElement("svg", {});
  sheet.append(lines);
  canvas.append(sheet);

  const placed = new Map();
  for (const node of scenario.nodes) {
    const box = element("div", {
      class: ["node", "k-" + node.kind, node.state, node.sel ? "sel" : "", node.changed ? "changed" : ""].filter(Boolean).join(" "),
      style: { left: node.x + "px", top: node.y + "px" },
    },
      element("span", { class: "pin" }, node.state === "ok" ? "✓" : node.state === "waiting" ? "…" : node.state === "blocked" ? "–" : "!"),
      element("span", { class: "kind" }, node.kindLabel),
      element("div", { class: "name" }, node.name),
      element("div", { class: "sub" }, node.sub || ""),
      node.flow ? element("div", { class: "flow" }, node.flow) : null,
      node.rate ? element("div", { class: "flow", style: { color: "var(--running)" } }, node.rate) : null,
      node.badge ? element("div", { class: "flow", style: { color: "var(--waiting)" } }, node.badge) : null,
      node.time ? element("div", {
        class: "timebar",
        style: { width: Math.round(node.time * 100) + "%", background: node.slow ? "var(--waiting)" : "var(--running)" },
      }) : null);
    sheet.append(box);
    placed.set(node.id, box);
  }

  requestAnimationFrame(() => {
    const frame = sheet.getBoundingClientRect();
    for (const edge of scenario.edges) {
      const fromBox = placed.get(edge.from);
      const toBox = placed.get(edge.to);
      if (!fromBox || !toBox) continue;
      const fromRect = fromBox.getBoundingClientRect();
      const toRect = toBox.getBoundingClientRect();
      const startX = fromRect.right - frame.left;
      const startY = fromRect.top + fromRect.height / 2 - frame.top;
      const endX = toRect.left - frame.left;
      const endY = toRect.top + toRect.height / 2 - frame.top;
      const mid = (startX + endX) / 2;
      const stroke = edge.cls === "drop" ? "var(--failed)" : edge.cls === "live" ? "var(--running)" : edge.cls === "trace" ? "var(--accent)" : "var(--border-strong)";
      lines.append(svgElement("path", {
        d: `M ${startX} ${startY} C ${mid} ${startY}, ${mid} ${endY}, ${endX - 7} ${endY}`,
        fill: "none", stroke, "stroke-width": edge.cls === "trace" ? 2.5 : 1.5,
        "stroke-dasharray": edge.cls === "live" ? "5 4" : "",
      }));
      lines.append(svgElement("path", {
        d: `M ${endX - 8} ${endY - 4} L ${endX} ${endY} L ${endX - 8} ${endY + 4} Z`, fill: stroke,
      }));
      // Above both nodes, so a long label never sits on a node's title.
      const above = Math.min(fromRect.top, toRect.top) - frame.top - 16;
      sheet.append(element("div", {
        class: ["edgelabel", edge.cls || ""].join(" "),
        style: { left: mid + "px", top: above + "px" },
      }, edge.label));
    }
  });
  return canvas;
}

function renderSQL(scenario) {
  const view = element("div", { class: "sql" });
  view.append(element("div", { style: { color: "var(--muted)", marginBottom: "12px" } }, scenario.sql.file));
  scenario.sql.lines.forEach((text, index) => {
    view.append(element("div", { class: ["line", scenario.sql.highlight.includes(index) ? "on" : ""].join(" ") },
      element("span", { class: "n" }, String(index + 1)),
      element("span", {}, text || " ")));
  });
  return view;
}

function renderRuns(scenario) {
  const view = element("div", { class: "runs" });
  const table = element("table", { class: "grid" });
  table.append(element("tr", {}, ["Run", "Cause", "State", "Duration", "Rows", "Decisions"].map((head) => element("th", {}, head))));
  for (const run of scenario.runs) {
    table.append(element("tr", { class: run.state === "failed" ? "bad" : "" },
      element("td", { style: { color: run.mark ? "var(--waiting)" : "" } }, "#" + run.id + (run.mark ? "  ◆ definition change" : "")),
      element("td", {}, run.cause),
      element("td", {}, element("span", { class: "state " + run.state }, run.state)),
      element("td", {}, run.dur),
      element("td", {}, run.rows),
      element("td", {}, run.dec)));
  }
  view.append(table);
  return view;
}

// ------------------------------------------------------------ timeline ----

function renderTimeline(scenario) {
  const strip = element("div", { class: "timeline" }, element("span", { class: "lbl" }, "Runs"));
  if (!scenario.timeline.length) {
    strip.append(element("span", { style: { color: "var(--faint)", fontSize: "var(--type-sm)" } },
      "no runs yet — this pipeline has never been deployed"));
    return strip;
  }
  for (const run of scenario.timeline) {
    strip.append(element("div", { class: ["run", run.state, run.sel ? "sel" : ""].join(" "), title: "update #" + run.id },
      run.mark ? element("span", { class: "mark" }) : null,
      run.state === "live" ? "▸" : run.id));
  }
  strip.append(element("span", { class: "lbl", style: { marginLeft: "10px" } }, "◆ definition change"));
  return strip;
}

// --------------------------------------------------------------- panel ----

const PANEL_TABS = ["rows", "compare", "profile", "expectations", "lineage", "diff"];

function renderPanel(scenario) {
  if (!scenario.panel) {
    return element("div", { class: "panel" },
      element("div", { class: "tabs" }),
      element("div", { class: "prov" }),
      element("div", { class: "body", style: { color: "var(--faint)", display: "grid", placeItems: "center" } },
        "Select a node to see its rows. The panel is never empty for long: a draft node shows a preview, a running node shows a live tap."));
  }
  const panel = scenario.panel;
  const tabs = element("div", { class: "tabs" },
    PANEL_TABS.map((name) => element("button", { class: name === panel.tab ? "on" : "" }, name)));
  const provenance = element("div", { class: "prov" },
    element("span", { class: "src " + panel.source }, panel.source),
    panel.live ? element("span", { class: "pip" }) : null,
    panel.prov,
    panel.pause ? element("button", { class: "btn", style: { marginLeft: "10px", padding: "1px 7px" } }, "Pause sample") : null,
    panel.compare ? element("button", { class: "btn", style: { marginLeft: "10px", padding: "1px 7px" } }, "✓ vs previous run") : null);
  return element("div", { class: "panel" }, tabs, provenance,
    element("div", { class: "body" }, renderPanelBody(panel.content)));
}

function renderPanelBody(content) {
  switch (content.type) {
    case "rows": return renderRows(content);
    case "compare": return renderCompare(content);
    case "profile": return renderProfile(content);
    case "expectations": return renderExpectations(content);
    case "lineage": return renderLineage(content);
    case "diff": return renderDiff(content);
    default: return element("div", {}, "");
  }
}

function headerRow(schema) {
  return element("tr", {}, schema.map((column) => element("th", { class: column.isNew ? "new" : "" },
    column.name, element("span", { class: "ty" }, column.type))));
}

function cellsFor(values, schema) {
  return values.map((value, index) => element("td", {
    class: [value === "null" ? "null" : "", schema && schema[index] && schema[index].isNew ? "new" : ""].join(" "),
  }, value));
}

function renderRows(content) {
  const table = element("table", { class: "grid" }, headerRow(content.schema));
  content.rows.forEach((row, index) => {
    const weight = content.weights ? content.weights[index] : 1;
    table.append(element("tr", { class: weight < 0 ? "neg" : "" },
      element("td", { style: { color: "var(--faint)", cursor: "pointer" }, title: "trace this row" }, "›"),
      cellsFor(row, content.schema),
      element("td", { style: { color: weight < 0 ? "var(--failed)" : "var(--faint)" } }, weight < 0 ? "−1 retracted" : "+1")));
  });
  const head = table.firstChild;
  head.prepend(element("th", {}, ""));
  head.append(element("th", {}, "weight"));
  return element("div", {}, table);
}

function renderCompare(content) {
  const left = element("table", { class: "grid" }, headerRow(content.schemaIn));
  const right = element("table", { class: "grid" }, headerRow(content.schemaOut));
  for (const row of content.rows) {
    left.append(element("tr", { class: row.out ? "" : "gone", title: row.why || "" }, cellsFor(row.in, content.schemaIn)));
    right.append(row.out
      ? element("tr", {}, cellsFor(row.out, content.schemaOut))
      : element("tr", { class: "gone" }, element("td", { colspan: content.schemaOut.length, style: { color: "var(--failed)" } }, row.why)));
  }
  return element("div", {},
    element("div", { class: "countbar" },
      element("b", {}, content.counts.in), " in → ", element("b", {}, content.counts.out), " out · ",
      element("span", { class: "dropped" }, content.counts.dropped + " dropped"),
      element("span", { style: { color: "var(--faint)", marginLeft: "10px" } }, "click a dropped row for the evaluation that removed it")),
    element("div", { class: "two" },
      element("div", {}, element("h4", {}, "Rows in"), left),
      element("div", {}, element("h4", {}, "Rows out"), right)));
}

function renderProfile(content) {
  const list = element("div", { class: "prof" });
  const tallest = Math.max(...content.columns.flatMap((column) => column.bars));
  for (const column of content.columns) {
    list.append(element("div", { class: "col" },
      element("div", { class: "nm" }, column.name, element("span", { class: "ty" }, column.type), column.isNew ? element("span", { class: "tag" }, " new") : null),
      element("div", { class: ["facts", "nulls", column.bad ? "bad" : ""].join(" ") },
        column.nulls === 0 ? "0 nulls" : column.nulls + " nulls" + (column.nullPct ? " (" + column.nullPct + ")" : "")),
      element("div", { class: "bars" }, column.bars.map((value) =>
        element("i", { style: { height: Math.max(2, Math.round((value / tallest) * 26)) + "px" } }))),
      element("div", { class: "facts" },
        column.distinct + " distinct · " + column.range,
        column.delta ? element("span", { class: "delta" }, "  " + column.delta) : null)));
  }
  return element("div", {},
    element("div", { class: "countbar" }, "click a figure to turn it into an expectation"),
    list);
}

function renderExpectations(content) {
  const wrap = element("div", {});
  for (const rule of content.rules) {
    const card = element("div", { class: ["rule", rule.failing ? "failing" : ""].join(" ") },
      element("div", { class: "hd" },
        element("span", { class: "nm" }, rule.name),
        element("span", { class: "pol" }, rule.policy),
        element("span", { class: "cond" }, rule.cond),
        element("span", { class: "nums" },
          rule.passed + " passed · ",
          element("span", { class: rule.failed === "0" ? "" : "f" }, rule.failed + " failed"),
          " · " + rule.dropped + " dropped")));
    if (rule.rows) {
      const table = element("table", { class: "grid", style: { marginTop: "8px" } }, headerRow(rule.schema));
      for (const row of rule.rows) {
        table.append(element("tr", { class: "bad" }, row.map((value, index) =>
          element("td", { class: value === "null" ? "null" : "", style: index === rule.badColumn ? { color: "var(--failed)", fontWeight: "700" } : {} }, value))));
      }
      card.append(element("div", { style: { color: "var(--muted)", fontSize: "var(--type-xs)", marginTop: "6px" } },
        "the rows that broke it — sampled, with the offending column marked"));
      card.append(table);
    }
    wrap.append(card);
  }
  return wrap;
}

function renderLineage(content) {
  const ladder = element("div", { class: "ladder" });
  for (const rung of content.rungs) {
    const block = element("div", { class: ["rung", rung.hit ? "hit" : "", rung.source ? "source" : ""].join(" ") },
      element("div", { class: "who" }, rung.who, element("span", { class: "kd" }, rung.kind)),
      element("div", { class: "what" }, element("span", { html: richText(rung.what) })));
    if (rung.fan) {
      const fan = element("div", { style: { marginTop: "6px" } });
      for (const row of rung.fan) {
        fan.append(element("div", { class: "what", style: { paddingLeft: "14px", color: row.bad ? "var(--text)" : "var(--muted)" } },
          element("span", { html: richText(row.what) }),
          element("span", { style: { color: "var(--faint)" } }, "  ← " + row.file + " line " + row.line)));
      }
      block.lastChild.append(fan);
    }
    if (rung.raw) {
      block.lastChild.append(element("div", { class: "raw" }, rung.raw));
      block.lastChild.append(element("div", { style: { color: "var(--faint)", fontSize: "var(--type-xs)", marginTop: "4px" } },
        "the raw bytes, unparsed — this is what the machine read"));
    }
    ladder.append(block);
  }
  if (content.unknown) ladder.append(element("div", { class: "unknown" }, content.unknown));
  return ladder;
}

function renderDiff(content) {
  const wrap = element("div", {});
  if (content.warn) wrap.append(element("div", { class: "warn", style: { marginBottom: "10px" } }, content.warn));
  wrap.append(element("div", { class: "diffrow" },
    element("span", { class: "lbl2" }, ""), element("span", { class: "lbl2" }, "previous"), element("span", { class: "lbl2" }, "selected")));
  for (const row of content.rows) {
    wrap.append(element("div", { class: "diffrow" },
      element("span", { class: "lbl2" }, row.label),
      element("span", { style: { color: "var(--muted)" } }, row.a),
      element("span", { class: row.dir }, row.b)));
  }
  return wrap;
}

// ----------------------------------------------------------- inspector ----

function renderInspector(scenario) {
  const panel = element("aside", { class: "inspector" },
    element("h2", {}, scenario.inspector.title),
    element("div", { class: "sub" }, scenario.inspector.sub));
  for (const block of scenario.inspector.blocks || []) panel.append(renderBlock(block));
  return panel;
}

function renderBlock(block) {
  switch (block.type) {
    case "heading":
      return element("h4", {}, block.text);
    case "info":
      return element("div", { class: "info" }, block.text);
    case "warn":
      return element("div", { class: "warn" }, block.text);
    case "err":
      return element("div", { class: "err" },
        element("div", { class: "msg" }, block.msg),
        element("div", { style: { color: "var(--muted)", marginTop: "5px", fontSize: "var(--type-xs)" } },
          "stage " + block.stage + " · kind " + block.kind + " · " + block.retries + " retries · epoch " + block.epoch));
    case "fields":
      return element("div", {}, block.fields.map((field) => element("div", { class: "field" },
        element("label", {}, field.label),
        element("div", { class: "input" }, field.value))));
    case "expr":
      return element("div", { class: "field" },
        element("label", {}, block.label),
        element("div", { class: "input" }, block.value, element("span", { style: { color: "var(--accent)" } }, "▏")),
        block.suggestions.length
          ? element("div", { class: "autocomplete" }, block.suggestions.map((item) =>
            element("div", { class: item.on ? "on" : "" }, item.name, element("span", { class: "ty" }, item.type))))
          : null);
    case "schema":
      return element("div", { class: "schemalist" }, block.columns.map((column) =>
        element("div", {}, column.name, element("span", { class: "ty" }, column.type),
          column.tag ? element("span", { class: "tag" }, column.tag) : null)));
    case "typestrip":
      return element("div", { class: "schemalist" }, block.columns.map((column) =>
        element("div", {},
          column.name,
          column.tag ? element("span", { class: "tag" }, column.tag) : null,
          element("span", { class: "ty" }, column.type + " · "),
          element("span", { style: { color: column.bad ? "var(--failed)" : "var(--faint)" } }, column.nulls + " nulls"))));
    case "steps":
      return element("div", { class: "schemalist" }, block.steps.map((step) =>
        element("div", {}, step.name,
          element("span", { class: "ty" }, step.rows),
          step.drop ? element("span", { style: { color: step.big ? "var(--waiting)" : "var(--muted)", marginLeft: "6px" } }, step.drop) : null)));
    case "changes":
      return element("div", { class: "schemalist" }, block.items.map((item) =>
        element("div", { style: { display: "block", borderLeft: "3px solid var(--waiting)", paddingLeft: "8px", marginBottom: "6px" } },
          element("b", {}, item.node), element("div", { style: { color: "var(--text-2)" } }, item.text))));
    case "suggestrule":
      return element("div", { class: "info" }, element("div", { style: { fontFamily: "var(--mono)" } }, block.text),
        element("div", { style: { marginTop: "6px", display: "flex", gap: "6px" } },
          block.policies.map((policy) => element("button", { class: "btn", style: { padding: "1px 7px" } }, policy))));
    case "url":
      return element("div", { class: "raw" }, block.text);
    default:
      return element("div", {});
  }
}

// ------------------------------------------------------------- overlay ----

function renderOverlay(scenario) {
  const overlay = scenario.overlay;
  if (!overlay) return null;
  const sheet = element("div", { class: "sheet" },
    element("h2", {}, overlay.title),
    element("div", { class: "sub" }, overlay.sub));

  if (overlay.kind === "picker") {
    for (const pick of overlay.picks) {
      sheet.append(element("div", { class: ["pick", pick.on ? "on" : ""].join(" ") },
        element("span", { class: "p" }, pick.path),
        element("span", { class: "m" }, pick.meta)));
    }
    sheet.append(element("h4", { style: { marginTop: "20px", color: "var(--muted)", fontSize: "var(--type-sm)" } }, overlay.sampleTitle));
    sheet.append(element("div", { style: { color: "var(--faint)", fontSize: "var(--type-xs)", fontFamily: "var(--mono)", marginBottom: "6px" } }, overlay.sampleProv));
    const table = element("table", { class: "grid" }, headerRow(overlay.schema));
    for (const row of overlay.rows) table.append(element("tr", {}, cellsFor(row, overlay.schema)));
    sheet.append(table);
    sheet.append(element("div", { class: "warn", style: { marginTop: "10px" } }, overlay.nulls));
  }

  if (overlay.kind === "deploy") {
    for (const decision of overlay.decisions) {
      sheet.append(element("div", { class: "dec" },
        element("span", { class: "t" }, decision.table),
        element("span", { class: "d " + decision.decision }, decision.decision),
        element("span", { class: "r" }, decision.reason || "nothing to do")));
    }
    sheet.append(element("div", { class: "info", style: { marginTop: "14px" } }, overlay.note));
  }

  sheet.append(element("div", { class: "actions" }, overlay.actions.map((action) =>
    element("button", { class: ["btn", action.kind].filter(Boolean).join(" ") }, action.label))));
  return element("div", { class: "scrim" }, sheet);
}

// ---------------------------------------------------------------- main ----

function currentScreen() {
  return new URLSearchParams(location.search).get("screen") || ORDER[0];
}

function renderStage(scenario) {
  const stage = element("div", { class: "stage" });
  const modes = element("div", { class: "modes" },
    ["canvas", "sql", "table", "runs"].map((mode) =>
      element("button", { class: mode === scenario.mode ? "on" : "" }, mode)),
    element("span", { class: "hint" }, "the selection does not change when the mode does"));
  stage.append(modes);
  if (scenario.mode === "sql") stage.append(renderSQL(scenario));
  else if (scenario.mode === "runs") stage.append(renderRuns(scenario));
  else stage.append(renderCanvas(scenario));
  stage.append(renderTimeline(scenario));
  stage.append(renderPanel(scenario));
  return stage;
}

function main() {
  const screen = currentScreen();
  const scenario = SCENARIOS[screen];
  if (!scenario) {
    document.body.append(element("div", { style: { padding: "40px" } }, "No such screen: " + screen));
    return;
  }
  document.title = "Journey " + scenario.journey + " · " + scenario.title;

  const shell = element("div", { class: "shell" });
  shell.append(renderRunBar(scenario));
  shell.append(renderRail(scenario));
  shell.append(renderStage(scenario));
  shell.append(renderInspector(scenario));
  document.body.append(shell);

  if (scenario.banner) {
    const banner = element("div", { class: "banner" },
      element("span", { html: richText(scenario.banner.text) }),
      element("div", { class: "grow" }),
      element("button", { class: "btn" }, scenario.banner.action));
    shell.insertBefore(banner, shell.firstChild.nextSibling);
    shell.style.gridTemplateRows = "48px 30px 1fr";
    shell.style.gridTemplateAreas = '"runbar runbar runbar" "banner banner banner" "rail stage inspector"';
    banner.style.gridArea = "banner";
  }

  const overlay = renderOverlay(scenario);
  if (overlay) document.body.append(overlay);

  const index = ORDER.indexOf(screen);
  const footer = element("div", {
    style: {
      position: "fixed", right: "14px", bottom: "10px", zIndex: "30", display: "flex", gap: "8px",
      alignItems: "center", background: "var(--panel)", border: "1px solid var(--border-strong)",
      borderRadius: "999px", padding: "5px 12px", boxShadow: "var(--shadow)", fontSize: "var(--type-sm)",
    },
  },
    element("a", { href: "index.html" }, "⌂ journeys"),
    element("span", { style: { color: "var(--faint)" } }, "·"),
    element("b", {}, "Journey " + scenario.journey),
    element("span", { style: { color: "var(--muted)" } }, scenario.doubt),
    element("button", { class: "btn", onclick: () => goTo(ORDER[(index + ORDER.length - 1) % ORDER.length]) }, "←"),
    element("button", { class: "btn", onclick: () => goTo(ORDER[(index + 1) % ORDER.length]) }, "→"));
  document.body.append(footer);

  document.addEventListener("keydown", (event) => {
    if (event.key === "ArrowRight") goTo(ORDER[(index + 1) % ORDER.length]);
    if (event.key === "ArrowLeft") goTo(ORDER[(index + ORDER.length - 1) % ORDER.length]);
  });
}

main();
