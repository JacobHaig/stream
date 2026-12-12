// Prototype B: nodes are HTML elements moved with CSS transforms; edges
// are one SVG layer underneath them. Plain HTML cannot draw a curve, so a
// pure-DOM canvas does not exist: this is the honest version of the idea.
//
// The bet is that a node that is a <div> gets real text layout, real
// focus and real accessibility for free, and that translate3d on a
// composited layer is cheaper than moving an SVG group.

import { NODE_KINDS, edgePoints, edgesByNode, curve, hitTest, portPosition, subtitle } from './model.js';

const SVGNS = 'http://www.w3.org/2000/svg';

export function domRenderer() {
  let graph = null;
  let viewport = null;
  let world = null;
  let edgeSvg = null;
  let edgeLayer = null;
  let nodeLayer = null;
  let overlayPath = null;
  const nodeElements = new Map();
  const edgeElements = new Map();
  let touching = new Map();

  function buildNode(node) {
    const box = document.createElement('div');
    box.className = 'dnode';
    box.style.width = node.width + 'px';
    box.style.height = node.height + 'px';
    const title = document.createElement('div');
    title.className = 'dnode-title';
    title.textContent = node.title;
    const detail = document.createElement('div');
    detail.className = 'dnode-detail';
    const badge = document.createElement('div');
    badge.className = 'dnode-badge';
    box.append(title, detail, badge);
    const spec = NODE_KINDS[node.kind];
    for (const port of spec.inputs) {
      const at = portPosition(node, port, 'in');
      const dot = document.createElement('i');
      dot.className = 'dport dport-in';
      dot.style.top = at.y - node.y + 'px';
      box.append(dot);
    }
    for (const port of spec.outputs) {
      const at = portPosition(node, port, 'out');
      const dot = document.createElement('i');
      dot.className = 'dport dport-out';
      dot.style.top = at.y - node.y + 'px';
      box.append(dot);
    }
    nodeElements.set(node.id, { box, detail, badge });
    return box;
  }

  return {
    name: 'dom',
    mount(host, graphIn, viewportIn) {
      graph = graphIn;
      viewport = viewportIn;
      world = document.createElement('div');
      world.className = 'dworld';
      edgeSvg = document.createElementNS(SVGNS, 'svg');
      edgeSvg.setAttribute('class', 'dedges');
      edgeLayer = document.createElementNS(SVGNS, 'g');
      edgeSvg.append(edgeLayer);
      nodeLayer = document.createElement('div');
      nodeLayer.className = 'dnodes';
      world.append(edgeSvg, nodeLayer);
      host.replaceChildren(world);
    },
    renderAll() {
      nodeElements.clear();
      edgeElements.clear();
      touching = edgesByNode(graph);
      const edgeFragment = document.createDocumentFragment();
      for (let index = 0; index < graph.edges.length; index++) {
        const points = edgePoints(graph, graph.edges[index], index);
        if (!points) continue;
        const path = document.createElementNS(SVGNS, 'path');
        path.setAttribute('class', 'edge');
        path.setAttribute('d', curve(points));
        edgeElements.set(graph.edges[index].id, path);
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
      parts.box.style.transform = 'translate3d(' + node.x + 'px,' + node.y + 'px,0)';
      const failing = node.errors.length > 0;
      parts.box.className = 'dnode' + (failing ? ' dnode-failing' : '') + (node.selected ? ' dnode-selected' : '');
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
        overlayPath = document.createElementNS(SVGNS, 'path');
        overlayPath.setAttribute('class', 'edge edge-pending');
        edgeLayer.append(overlayPath);
      }
      overlayPath.setAttribute('d', 'M' + at.x + ' ' + at.y + ' L' + connecting.x + ' ' + connecting.y);
    },
    setViewport(next) {
      viewport = next;
      world.style.transform = 'translate3d(' + next.panX + 'px,' + next.panY + 'px,0) scale(' + next.zoom + ')';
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
