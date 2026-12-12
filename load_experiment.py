"""Measure throughput and latency under a fixed per-leader service cost."""
import csv
from pathlib import Path
from statistics import median

from salonbook.harness import build_multi_cluster
from salonbook.loadgen import generate_requests
from salonbook.metrics import latency_summary

GROUPS = (1, 3, 5)
RATES = (100, 200, 400, 600, 800)
SEEDS = (1, 2, 3)
WINDOW_MS = 3000
SERVICE_MS = 5
SALONS = 5000


def measure(requests, groups_count, rate, seed):
    sim, groups, client = build_multi_cluster(
        num_salons=SALONS, num_groups=groups_count, seed=seed, service_ms=SERVICE_MS,
        timeout=200,
    )
    sim.run(500)
    # Start with known leaders to measure service capacity after discovery.
    for group, replicas in groups.items():
        client.group_leaders[group] = next(r.id for r in replicas if r.is_leader)
    start = sim.now
    count = rate * WINDOW_MS // 1000
    for index, request in enumerate(requests[:count]):
        sim.schedule(index * 1000 // rate, lambda request=request: client.submit(request))
    sim.run(start + WINDOW_MS)
    during_load = len(client.replied_at)
    sim.run(start + WINDOW_MS + count * SERVICE_MS + 100)
    while client.pending:
        sim.run(sim.now + 200)
    latency = latency_summary(client, client.started_at, sim.now - start)
    return dict(seed=seed, groups=groups_count, offered_rps=rate, requests=count,
                replies_in_window=during_load, throughput_rps=during_load * 1000 / WINDOW_MS,
                **latency)


def draw_graph(rows, path):
    from reportlab.graphics import renderSVG
    from reportlab.graphics.charts.lineplots import LinePlot
    from reportlab.graphics.shapes import Drawing, Line, Rect, String
    from reportlab.lib.colors import HexColor, white

    figure = Drawing(880, 400)
    figure.add(Rect(0, 0, figure.width, figure.height, fillColor=white, strokeColor=None))
    def label(x, y, text, size=11):
        figure.add(String(x, y, text, fontName="Helvetica", fontSize=size))

    label(30, 365, "Booking service under increasing load", 22)
    label(30, 342, "5,000 salons   /   3 replicas per group   /   5 ms per client message at the leader")
    colors = ("#00689D", "#B24B17", "#437929")
    for idx, (group, color) in enumerate(zip(GROUPS, colors)):
        x = 35 + 110 * idx
        figure.add(Line(x, 317, x + 20, 317, strokeColor=HexColor(color), strokeWidth=3))
        label(x + 25, 313, f"{group} group" if group == 1 else f"{group} groups")
    for index, (field, title) in enumerate((
        ("throughput_rps", "Completed replies / simulated second"),
        ("p95_including_unanswered_ms", "p95 including unanswered requests (ms)"),
    )):
        x = 65 + 430 * index
        label(x, 277, title, 14)
        plot = LinePlot()
        plot.x, plot.y, plot.width, plot.height = x, 82, 325, 175
        plot.xValueAxis.valueMin = 0
        plot.xValueAxis.valueMax = 800
        plot.xValueAxis.valueSteps = [0, 200, 400, 600, 800]
        plot.yValueAxis.valueMin = 0
        plot.data = [
            [(rate, median(r[field] for r in rows if r["groups"] == group and r["offered_rps"] == rate))
             for rate in RATES] for group in GROUPS
        ]
        for line, color in enumerate(colors):
            plot.lines[line].strokeColor = HexColor(color)
            plot.lines[line].strokeWidth = 2.5
        figure.add(plot)
        label(x + 55, 53, "Offered requests / simulated second")
    label(30, 15, f"Median of 3 seeds. In doubt per run: {min(r['in_doubt'] for r in rows)}–{max(r['in_doubt'] for r in rows)}. Unanswered requests count as the full run duration.")
    renderSVG.drawToFile(figure, str(path))


def main():
    rows = []
    for seed in SEEDS:
        requests = generate_requests(SALONS, max(RATES) * WINDOW_MS // 1000, seed, retry_prob=0)
        for group in GROUPS:
            for rate in RATES:
                rows.append(measure(requests, group, rate, seed))
    output = Path("artifacts")
    output.mkdir(exist_ok=True)
    with (output / "load-sweep.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)
    draw_graph(rows, output / "load-sweep.svg")


if __name__ == "__main__":
    main()
