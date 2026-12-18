// Pins the theme and sidebar width before the first paint, so the page never flashes the wrong
// one. Not a module, so it runs synchronously from <head>; kept out of the
// HTML so a strict Content-Security-Policy (script-src 'self') works.
//
// Three states. "system" leaves data-theme off and lets tokens.css follow
// prefers-color-scheme; "light" and "dark" pin it. Nothing else reads the
// stored value.
(function () {
  try {
    if (localStorage.getItem('stream.sidebar') === 'compact') document.documentElement.dataset.sidebar = 'compact';
  } catch (e) { /* storage disabled */ }
  var chosen = null;
  try { chosen = localStorage.getItem('stream.theme'); } catch (e) { /* storage disabled */ }
  if (chosen === 'light' || chosen === 'dark') document.documentElement.dataset.theme = chosen;
  else delete document.documentElement.dataset.theme;
})();
