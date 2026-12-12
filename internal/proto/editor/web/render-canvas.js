// Prototype C: one <canvas>, everything drawn by hand.
//
// A canvas has no retained elements, so a change means redrawing. Two
// things keep that cheap: the edges are drawn into an offscreen canvas and
// only rebuilt when the graph's shape or the viewport changes, and the draw
// skips anything outside the visible rectangle. A drag then redraws the
// node layer alone.
//
// What it costs: no DOM for a node, so no text selection, no focus ring, no
// screen reader, no hit testing from the browser. The editor would have to
// provide all of that itself.

import { NODE_KINDS, edgePoints, hitTest, portPosition, subtitle, PORT_RADIUS } from './model.js';

const COLORS = {
  box: '#1b2130',
  boxError: '#2a1a1d',
  border: '#39415a',
  borderError: '#d1495b',
  borderSelected: '#5b9cff',
  title: '#e6ebf5',
  detail: '#9aa6bf',
  badge: '#ff8f9b',
  edge: '#4a5570',
  port: '#7f8aa6',
};

export function canvasRenderer() {
  let graph = null;
  let viewport = null;
  let host = null;
  let canvas = null;
  let context = null;
  let edgeCanvas = null;
  let edgeContext = null;
  let edgesStale = true;
  let ratio = 1;
  let frameRequested = false;

  function resize() {
    const box = host.getBoundingClientRect();
    ratio = window.devicePixelRatio || 1;
    for (const target of [canvas, edgeCanvas]) {
      target.width = Math.max(1, Math.round(box.width * ratio));
      target.height = Math.max(1, Math.round(box.height * ratio));
    }
    canvas.style.width = box.width + 'px';
    canvas.style.height = box.height + 'px';
    edgesStale = true;
  }

  function drawEdges() {
    const context2d = edgeContext;
    context2d.setTransform(1, 0, 0, 1, 0, 0);
    context2d.clearRect(0, 0, edgeCanvas.width, edgeCanvas.height);
    context2d.setTransform(ratio * viewport.zoom, 0, 0, ratio * viewport.zoom, ratio * viewport.panX, ratio * viewport.panY);
    context2d.lineWidth = 1.6;
    context2d.strokeStyle = COLORS.edge;
    context2d.beginPath();
    for (let index = 0; index < graph.edges.length; index++) {
      const points = edgePoints(graph, graph.edges[index], index);
      if (!points) continue;
      context2d.moveTo(points.x1, points.y1);
      context2d.bezierCurveTo(points.cx1, points.cy1, points.cx2, points.cy2, points.x2, points.y2);
    }
    context2d.stroke();
    edgesStale = false;
  }

  function visibleRect() {
    const box = host.getBoundingClientRect();
    return {
      left: -viewport.panX / viewport.zoom - 200,
      top: -viewport.panY / viewport.zoom - 200,
      right: (box.width - viewport.panX) / viewport.zoom + 200,
      bottom: (box.height - viewport.panY) / viewport.zoom + 200,
    };
  }

  function drawNodes(connecting) {
    context.setTransform(1, 0, 0, 1, 0, 0);
    context.clearRect(0, 0, canvas.width, canvas.height);
    if (edgesStale) drawEdges();
    context.drawImage(edgeCanvas, 0, 0);
    context.setTransform(ratio * viewport.zoom, 0, 0, ratio * viewport.zoom, ratio * viewport.panX, ratio * viewport.panY);
    const view = visibleRect();
    const scale = viewport.zoom;
    for (const node of graph.nodes) {
      if (node.x > view.right || node.x + node.width < view.left || node.y > view.bottom || node.y + node.height < view.top) continue;
      const failing = node.errors.length > 0;
      context.fillStyle = failing ? COLORS.boxError : COLORS.box;
      context.strokeStyle = node.selected ? COLORS.borderSelected : failing ? COLORS.borderError : COLORS.border;
      context.lineWidth = node.selected ? 2 : 1;
      roundRect(context, node.x, node.y, node.width, node.height, 8);
      context.fill();
      context.stroke();
      if (scale > 0.4) {
        context.fillStyle = COLORS.title;
        context.font = '600 13px system-ui, sans-serif';
        context.fillText(clip(node.title, 22), node.x + 12, node.y + 20);
        context.fillStyle = COLORS.detail;
        context.font = '11px system-ui, sans-serif';
        context.fillText(clip(subtitle(node), 26), node.x + 12, node.y + 38);
        if (failing) {
          context.fillStyle = COLORS.badge;
          context.fillText('▲ ' + clip(node.errors[0].message, 24), node.x + 12, node.y + 55);
        }
      }
      const spec = NODE_KINDS[node.kind];
      context.fillStyle = COLORS.port;
      for (const port of spec.inputs) dot(context, portPosition(node, port, 'in'));
      for (const port of spec.outputs) dot(context, portPosition(node, port, 'out'));
    }
    if (connecting && connecting.node) {
      const at = portPosition(connecting.node, connecting.port, connecting.side);
      context.strokeStyle = COLORS.borderSelected;
      context.lineWidth = 2;
      context.beginPath();
      context.moveTo(at.x, at.y);
      context.lineTo(connecting.x, connecting.y);
      context.stroke();
    }
  }

  let pendingConnection = null;

  function schedule() {
    if (frameRequested) return;
    frameRequested = true;
    requestAnimationFrame(() => {
      frameRequested = false;
      drawNodes(pendingConnection);
    });
  }

  return {
    name: 'canvas',
    // drawNow lets the benchmark measure the redraw itself rather than
    // whenever the next animation frame happens to land.
    drawNow() {
      drawNodes(pendingConnection);
    },
    mount(hostIn, graphIn, viewportIn) {
      host = hostIn;
      graph = graphIn;
      viewport = viewportIn;
      canvas = document.createElement('canvas');
      canvas.className = 'stage';
      edgeCanvas = document.createElement('canvas');
      context = canvas.getContext('2d');
      edgeContext = edgeCanvas.getContext('2d');
      host.replaceChildren(canvas);
      resize();
      window.addEventListener('resize', () => {
        resize();
        schedule();
      });
    },
    renderAll() {
      edgesStale = true;
      drawNodes(pendingConnection);
    },
    renderNode() {
      schedule();
    },
    renderEdges() {
      edgesStale = true;
      schedule();
    },
    renderOverlay(connecting) {
      pendingConnection = connecting;
      schedule();
    },
    setViewport(next) {
      viewport = next;
      edgesStale = true;
      schedule();
    },
    hitTest(x, y) {
      return hitTest(graph, x, y);
    },
    destroy() {},
  };
}

function dot(context, at) {
  context.beginPath();
  context.arc(at.x, at.y, PORT_RADIUS - 2, 0, Math.PI * 2);
  context.fill();
}

function roundRect(context, x, y, width, height, radius) {
  context.beginPath();
  context.moveTo(x + radius, y);
  context.arcTo(x + width, y, x + width, y + height, radius);
  context.arcTo(x + width, y + height, x, y + height, radius);
  context.arcTo(x, y + height, x, y, radius);
  context.arcTo(x, y, x + width, y, radius);
  context.closePath();
}

function clip(text, limit) {
  return text.length > limit ? text.slice(0, limit - 1) + '…' : text;
}
