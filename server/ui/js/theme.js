// Sets the theme before the first paint to avoid a flash. Not a module, so
// it runs synchronously from <head>; kept out of the HTML so a strict
// Content-Security-Policy (script-src 'self') works.
(function () {
  var t = null;
  try { t = localStorage.getItem('stream.theme'); } catch (e) { /* storage disabled */ }
  if (!t) t = window.matchMedia && matchMedia('(prefers-color-scheme: light)').matches ? 'light' : 'dark';
  document.documentElement.dataset.theme = t;
})();
