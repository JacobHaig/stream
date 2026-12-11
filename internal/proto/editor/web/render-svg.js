// Prototype A: everything is SVG. One <g> per node, one <path> per edge,
// one <g> around the lot for pan and zoom. This is what server/ui/js/dag.js
// already does for the read-only pipeline graph, so it is the approach the
// repo would get for free.

import { NODE_KINDS, edgePoints, edgesByNode, curve, hitTest, portPosition, subtitle, PORT_RADIUS } from './model.js';

const SVGNS = 'http://www.w3.org/2000/svg';

function svg(tag, attributes) {
  const node = document.createElementNS(SVGNS, tag);
  for (const [name, value] of Object.entries(attributes || {})) node.setAttribute(name, value);
  return node;
}

export function svgRenderer() {
  let graph = null;
  let viewport = null;
  let root = null;
  let world = null;
  let edgeLayer = null;
  let nodeLayer = null;
  let overlayLayer = null;
  let overlayPath = null;
  const nodeElements = new Map();
  const edgeElements = new Map();
  let touching = new Map();

  function buildNode(node) {
    const group = svg('g', { class: 'node', transform: 'translate(' + node.x + ' ' + node.y + ')' });
    group.append(svg('rect', { class: 'node-box', width: node.width, height: node.height, rx: 8 }));
    const title = svg('text', { class: 'node-title', x: 12, y: 22 });
    title.textContent = node.title;
    group.append(title);
    const detail = svg('text', { class: 'node-detail', x: 12, y: 40 });
    detail.textContent = subtitle(node);
    group.append(detail);
    const badge = svg('text', { class: 'node-badge', x: 12, y: 56 });
    group.append(badge);
    const spec = NODE_KINDS[node.kind];
    for (const port of spec.inputs) {
      const at = portPosition(node, port, 'in');
      group.append(svg('circle', { class: 'port port-in', cx: at.x - node.x, cy: at.y - node.y, r: PORT_RADIUS }));
    }
    for (const port of spec.outputs) {
      const at = portPosition(node, port, 'out');
      group.append(svg('circle', { class: 'port port-out', cx: at.x - node.x, cy: at.y - node.y, r: PORT_RADIUS }));
    }
    nodeElements.set(node.id, { group, title, detail, badge });
    return group;
  }

  return {
    name: 'svg',
    mount(host, graphIn, viewportIn) {
      graph = graphIn;
      viewport = viewportIn;
      root = svg('svg', { class: 'stage' });
      world = svg('g', {});
      edgeLayer = svg('g', { class: 'edges' });
      nodeLayer = svg('g', { class: 'nodes' });
      overlayLayer = svg('g', { class: 'overlay' });
      world.append(edgeLayer, nodeLayer, overlayLayer);
      root.append(world);
      host.replaceChildren(root);
    },
    renderAll() {
      nodeElements.clear();
      edgeElements.clear();
      touching = edgesByNode(graph);
      const edgeFragment = document.createDocumentFragment();
      for (let index = 0; index < graph.edges.length; index++) {
        const edge = graph.edges[index];
        const points = edgePoints(graph, edge, index);
        if (!points) continue;
        const path = svg('path', { class: 'edge', d: curve(points) });
        edgeElements.set(edge.id, path);
        edgeFragment.append(path);
      }
      edgeLayer.replaceChildren(edgeFragment);
      const nodeFragment = document.createDocumentFragment();
      for (const node of graph.nodes) nodeFragment.append(buildNode(node));
      nodeLayer.replaceChildren(nodeFragment);
      for (const node of graph.nodes) this.renderNode(node);
      this.setViewport(viewport);
    },
    renderNode(node) {
      let parts = nodeElements.get(node.id);
      if (!parts) {
        nodeLayer.append(buildNode(node));
        parts = nodeElements.get(node.id);
      }
      parts.group.setAttribute('transform', 'translate(' + node.x + ' ' + node.y + ')');
      const failing = node.errors.length > 0;
      parts.group.setAttribute('class', 'node' + (failing ? ' node-error' : '') + (node.selected ? ' node-selected' : ''));
      parts.detail.textContent = subtitle(node);
      parts.badge.textContent = failing ? '▲ ' + node.errors[0].message : '';
    },
    renderEdges(nodeIds) {
      for (const id of nodeIds) {
        for (const edge of touching.get(id) || []) {
          const path = edgeElements.get(edge.id);
          if (!path) continue;
          const points = edgePoints(graph, edge, 0);
          if (points) path.setAttribute('d', curve(points));
        }
      }
    },
    renderOverlay(connecting) {
      if (!connecting) {
        if (overlayPath) overlayPath.remove();
        overlayPath = null;
        return;
      }
      const at = portPosition(connecting.node, connecting.port, connecting.side);
      if (!overlayPath) {
        overlayPath = svg('path', { class: 'edge edge-pending' });
        overlayLayer.append(overlayPath);
      }
      overlayPath.setAttribute('d', 'M' + at.x + ' ' + at.y + ' L' + connecting.x + ' ' + connecting.y);
    },
    setViewport(next) {
      viewport = next;
      world.setAttribute('transform', 'translate(' + next.panX + ' ' + next.panY + ') scale(' + next.zoom + ')');
    },
    hitTest(x, y) {
      return hitTest(graph, x, y);
    },
    destroy() {
      nodeElements.clear();
      edgeElements.clear();
    },
  };
}
