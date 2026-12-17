// Keep the CSV as entered until a cell changes. A quoted field can span
// lines, and a doubled quote inside one stands for a single quote.
import { h, fill } from '../util.js';
import { field } from '../components.js';

const byteLimit = 64 * 1024;
const gridLimit = 500;
const byteLength = text => new TextEncoder().encode(text).length;

function parse(text, separator = ',') {
  const rows = [];
  let row = [], value = '', quoted = false, closed = false;
  for (let index = 0; index <= text.length; index++) {
    const char = text[index];
    if (quoted) {
      if (char == null) throw Error('Close the quoted field on row ' + (rows.length + 1) + '.');
      if (char !== '"') value += char;
      else if (text[index + 1] === '"') { value += '"'; index++; }
      else { quoted = false; closed = true; }
    } else if (char === separator || char === '\n' || char == null) {
      if (char === separator || row.length || value || closed) row.push(value);
      if (char !== separator && row.length) {
        if (rows.length && row.length !== rows[0].length) {
          throw Error('Row ' + (rows.length + 1) + ' needs ' + rows[0].length + ' fields.');
        }
        rows.push(row);
        row = [];
      }
      value = '';
      closed = false;
    } else if (char === '"' && !value && !closed) quoted = true;
    else if (closed || char === '"') throw Error('Check the quotes on row ' + (rows.length + 1) + '.');
    else value += char;
  }
  return rows;
}

function encode(rows) {
  return rows.map(row => row.map(value => !value || /[,"\n\r]/.test(value)
    ? '"' + value.replaceAll('"', '""') + '"' : value).join(',')).join('\n');
}

export function manualData(editing, apply) {
  const input = h('textarea', { class: 'input', rows: 3, spellcheck: 'false', autocomplete: 'off',
    placeholder: 'customer_id,customer_name\n1,Ada\n2,Lin' });
  input.value = editing?.fields.csv || '';
  // A textarea normalizes CRLF to LF. Opening and accepting an existing
  // source without edits must preserve its original SQL literal.
  const original = input.value;
  const data = () => editing && input.value === original ? editing.fields.csv : input.value;
  const status = h('div', { role: 'status', class: 'help' });
  const grid = h('div', { class: 'ed-manual-grid' });
  const save = h('button', { class: 'btn primary', onclick: () => apply(data()) },
    editing ? 'Update data' : 'Add data');
  const keep = h('button', { class: 'btn sm', onclick: () => validate() }, 'Keep previous rows');
  const addRow = h('button', { class: 'btn sm', onclick: () => {
    rows.push(rows[0].map(() => ''));
    render(rows.length - 1, 0);
  } }, 'Add row');
  const addColumn = h('button', { class: 'btn sm', onclick: () => {
    for (const row of rows) row.push('');
    render(0, rows[0].length - 1);
  } }, 'Add column');
  let rows;
  function validate(problem) {
    keep.hidden = true;
    const bytes = byteLength(data());
    if (bytes > byteLimit) problem = 'Data exceeds 64 KiB.';
    else if (!problem) {
      const names = rows[0]?.map(name => name.trim().toLowerCase());
      if (!names || names.includes('')) problem = 'Name each column in the first row.';
      else if (new Set(names).size !== names.length) problem = 'Use a different name for each column.';
      else if (rows.length < 2) problem = 'Add at least one data row.';
    }
    save.disabled = !!problem;
    status.textContent = (problem || (rows.length === 2 ? '1 data row' : (rows.length - 1) + ' data rows')) + ' · ' + bytes.toLocaleString() + ' / 65,536 bytes';
  }

  function rejectPaste(reason) {
    save.disabled = true;
    keep.hidden = false;
    status.textContent = 'Paste failed. Rows unchanged. ' + reason;
  }

  function sync() {
    input.value = encode(rows);
    validate();
  }

  function render(line, column) {
    if (line != null) sync();
    const width = rows[0]?.length || 0;
    addRow.disabled = !width || (rows.length + 1) * width > gridLimit;
    addColumn.disabled = !width || rows.length * (width + 1) > gridLimit;
    if (!width) return fill(grid);
    // A small CSV can contain tens of thousands of cells. Keep the full
    // text editable without building that many controls.
    if (rows.length * width > gridLimit) return fill(grid, 'Edit grids over ' + gridLimit + ' cells in the CSV box.');
    const table = h('table', { 'aria-label': 'Edit data' }, h('tbody', null,
      rows.map((row, index) => h('tr', null,
        h('th', { scope: 'row' }, index ? index : 'Header'),
        row.map((value, offset) => {
          const cell = h('textarea', { class: 'input', rows: 1, wrap: 'off', spellcheck: 'false',
            'aria-label': (index ? 'Row ' + index : 'Header') + ', column ' + (offset + 1),
            onpaste(event) { pasteCells(event, index, offset); },
            oninput() { row[offset] = cell.value; sync(); } });
          cell.value = value;
          return h('td', null, cell);
        })))));
    fill(grid, table);
    if (line != null) table.rows[line].cells[column + 1].firstChild.focus();
  }

  // A block pasted into the grid starts at the selected cell. Keep
  // ordinary text (including a single comma-containing value) in one cell.
  function pasteCells(event, line, column) {
    const text = event.clipboardData?.getData('text/plain')?.replaceAll('\r\n', '\n');
    if (!text) return;
    const oversized = byteLength(text) > byteLimit;
    if (!oversized && !/[\t\n]/.test(text)) return;
    event.preventDefault();
    if (oversized) return rejectPaste('Paste exceeds 64 KiB.');
    let block;
    try { block = parse(text, text.includes('\t') ? '\t' : ','); }
    catch (error) { return rejectPaste(error.message); }
    if (!block.length) return rejectPaste('Paste at least one row.');
    const height = Math.max(line + block.length, rows.length);
    const width = Math.max(column + block[0].length, rows[0].length);
    if (height * width > gridLimit) return rejectPaste('Paste large selections in the CSV box.');
    // The selection can fit on its own but exceed the limit with the existing rows.
    const next = Array.from({ length: height }, (_, index) => rows[index]?.slice() || []);
    for (const row of next) while (row.length < width) row.push('');
    block.forEach((row, index) => next[line + index].splice(column, row.length, ...row));
    if (byteLength(encode(next)) > byteLimit) return rejectPaste('Data would exceed 64 KiB.');
    rows = next;
    render(line, column);
  }

  function read() {
    rows = [];
    try {
      if (byteLength(input.value) <= byteLimit) rows = parse(input.value);
      if (!input.value) rows = [['', ''], ['', '']];
      validate();
    } catch (error) { validate(error.message); }
    render();
  }
  input.addEventListener('input', read);
  input.addEventListener('paste', event => {
    const text = event.clipboardData?.getData('text/plain');
    if (!text?.includes('\t') || byteLength(text) > byteLimit) return;
    // Spreadsheet selections are tab-separated. Leave ordinary CSV (which
    // can have tabs in its values) alone when it already has a comma header.
    const header = text.split('\n', 1)[0];
    if (!header.includes('\t') || header.includes(',')) return;
    try {
      const pasted = parse(text.replaceAll('\r\n', '\n'), '\t');
      event.preventDefault();
      input.setRangeText(encode(pasted), input.selectionStart, input.selectionEnd, 'end');
      read();
    } catch { /* Keep the original text for correction. */ }
  });
  function example(label, text) {
    return h('button', { class: 'btn sm', onclick: () => { input.value = text; read(); input.focus(); } }, label);
  }

  read();
  return h('div', { class: 'ed-manual' },
    h('strong', null, 'Use non-secret data only. These rows are saved in the SQL file.'),
    field('CSV with column names', input, { help: 'Paste comma-separated rows or a spreadsheet selection. Double quotes protect commas and line breaks.' }),
    h('details', null, h('summary', null, 'Try a join'),
      h('p', null, 'Add Orders and Customers as separate sources. Connect Orders on the left and Customers on the right. Join on ',
        h('code', null, 'left_rows.customer_id = right_rows.id'), '.'),
      h('div', { class: 'row' }, 'Replace data with',
        example('Orders', 'order_id,customer_id,amount\n101,1,45\n102,2,30\n103,1,25'),
        example('Customers', 'id,customer_name\n1,"Lee, Ada"\n2,Lin'))),
    status, keep, h('div', { class: 'row' }, addRow, addColumn, save), grid);
}
