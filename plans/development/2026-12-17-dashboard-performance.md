# Dashboard interaction timing

## Results

Chromium 160.0.8195.19 headless, 1366 by 850. Five consecutive base/head pairs during coordinator's isolated slot, fresh page contexts on the same browser. All ten passed with no page or console errors. Compared base JS from git show 1f0b23d against head JS with identical tests/dashboard.html?compare. In-memory route fulfillment and mocked fetch/EventSource use local fixture data only. No service, listener, build, user data or system settings involved. Browser-side elapsed milliseconds including a synchronous layout read. Excludes network latency and does not time the final paint. These are ordered interactions, so route measurements include cleanup of the preceding page.

| Interaction | Base median [range] | Head median [range] |
| --- | --- | --- |
| Initial pipeline list reads (count) | 2 [2–2] | 1 [1–1] |
| Four filter inputs, 100 pipelines | 37 [36.4–37.3] | 9.8 [9.8–9.9] |
| Open 100 versions | 26.1 [25.5–29.4] | 19.3 [19.2–19.7] |
| Open run with 100 events | 14.8 [14.6–15.8] | 12.6 [9.6–12.8] |
| Open 500 events | 53 [50.2–55.7] | 23.1 [22.9–26.4] |
| Roll log forward by one event with focus | 61.1 [59.3–61.5] | 10 [9.9–10.1] |
| Navigate from log to workloads | 12.2 [11.7–12.8] | 4.5 [4.4–5] |
| Layout only, 160 nodes and 400 edges | 4.3 [4.2–4.4] | 1.8 [1.7–4.3] |

The layout ranges overlap, so no measured speed claim there. Other ranges separate and median differences exceed 10 percent. Costs remain in table DOM creation and layout, measuring visible rows and comparing the entire event window before reuse. Graph ordering still takes up to 16 sweeps and position refinement up to 24. No RSS or backend throughput claim.

## Canvas timing

check.cjs bench timed 60 synchronous alternating Shift+Tab and ArrowLeft events with performance.now() after focusing the last step of a reversed chain in a 600×400 host. Six alternating runs per side compare 1f0b23d with c3f8403. See timings.txt. Results are medians and ranges in milliseconds per 60 events.

| Steps | Base | Branch |
| --- | --- | --- |
| 300 | 15.7 (15.2–17.1) | 11.4 (11.2–11.6) |
| 3,000 | 47.75 (46.6–51.1) | 15.8 (15.4–19.5) |

This isolates keyboard navigation on the canvas. Every key previously rebuilt the entire traversal order. Ordering now runs lazily after structural changes and horizontal navigation uses incident edges. Viewport refresh still scans all nodes and paths as the user pans. These timings omit panel updates, planner requests, and frame presentation.


## Dashboard samples

```text
160.0.8195.19
base PASS {"initialListRequests":2,"filter":37.3,"versions":29.4,"run":15.8,"events":54.6,"live":61.2,"workloads":12.8,"layout":4.4} []
head PASS {"initialListRequests":1,"filter":9.8,"versions":19.3,"run":12.8,"events":23.1,"live":9.9,"workloads":4.5,"layout":1.8} []
base PASS {"initialListRequests":2,"filter":36.7,"versions":25.5,"run":14.6,"events":55.7,"live":60.4,"workloads":12.8,"layout":4.2} []
head PASS {"initialListRequests":1,"filter":9.9,"versions":19.7,"run":9.7,"events":26.3,"live":10,"workloads":4.5,"layout":1.9} []
base PASS {"initialListRequests":2,"filter":37.1,"versions":26,"run":14.6,"events":50.3,"live":61.1,"workloads":11.7,"layout":4.2} []
head PASS {"initialListRequests":1,"filter":9.8,"versions":19.2,"run":12.6,"events":22.9,"live":10,"workloads":4.4,"layout":4.3} []
base PASS {"initialListRequests":2,"filter":36.4,"versions":26.1,"run":14.8,"events":53,"live":61.5,"workloads":12.2,"layout":4.3} []
head PASS {"initialListRequests":1,"filter":9.8,"versions":19.7,"run":12.7,"events":23,"live":10.1,"workloads":5,"layout":1.7} []
base PASS {"initialListRequests":2,"filter":37,"versions":26.2,"run":14.8,"events":50.2,"live":59.3,"workloads":12,"layout":4.4} []
head PASS {"initialListRequests":1,"filter":9.8,"versions":19.3,"run":9.6,"events":26.4,"live":10,"workloads":4.4,"layout":1.8} []
```
