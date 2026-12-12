"""Compare current overload handling to the recorded pre-admission baseline."""
import csv
from pathlib import Path
from statistics import median

from load_experiment import RATES, SALONS, SEEDS, SERVICE_MS, WINDOW_MS
from salonbook.harness import build_multi_cluster
from salonbook.loadgen import generate_requests

OUTPUT = Path("artifacts")
OBSERVATION_MS = 12_000


def measurements(policy):
    rows = []
    for seed in SEEDS:
        requests = generate_requests(SALONS, max(RATES) * WINDOW_MS // 1000, seed, retry_prob=0)
        for rate in RATES:
            sim, groups, client = build_multi_cluster(SALONS, 1, seed=seed, timeout=200,
                                                       service_ms=SERVICE_MS)
            sim.run(500)
            client.group_leaders[0] = next(r.id for r in groups[0] if r.is_leader)
            count = rate * WINDOW_MS // 1000
            for index, request in enumerate(requests[:count]):
                sim.schedule(index * 1000 // rate, lambda request=request: client.submit(request))
            sim.run(sim.now + OBSERVATION_MS)
            confirmed = sum(result.ok for result in client.results.values())
            rows.append(dict(policy=policy, seed=seed, offered_rps=rate, submitted=count,
                             confirmed=confirmed, replies=len(client.results), sends=client.total_sends,
                             pending=len(client.pending), in_doubt=len(client.in_doubt),
                             goodput_rps=confirmed * 1000 / OBSERVATION_MS))
    return rows


def write_csv(rows, path):
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)


def main():
    from reportlab.graphics import renderSVG
    from reportlab.graphics.charts.lineplots import LinePlot
    from reportlab.graphics.shapes import Drawing, Rect, String
    from reportlab.lib.colors import HexColor, white

    with (OUTPUT / "goodput-before.csv").open() as stream:
        rows = list(csv.DictReader(stream))
    rows.extend(measurements("after"))
    write_csv(rows, OUTPUT / "goodput.csv")
    figure = Drawing(650, 340)
    figure.add(Rect(0, 0, figure.width, figure.height, fillColor=white, strokeColor=None))
    figure.add(String(40, 305, "Confirmed bookings under overload", fontSize=20))
    figure.add(String(40, 279, "1 Raft group   /   5 ms service   /   200 ms timeout   /   median of 3 seeds"))
    plot = LinePlot()
    plot.x, plot.y, plot.width, plot.height = 65, 75, 520, 160
    plot.yValueAxis.valueMin = 0
    plot.xValueAxis.valueSteps = list(RATES)
    plot.data = []
    for index, (policy, color) in enumerate((("before", "#ac4916"), ("after", "#006897"))):
        plot.data.append([(rate, median(float(r["goodput_rps"]) for r in rows
                           if r["policy"] == policy and int(r["offered_rps"]) == rate)) for rate in RATES])
        plot.lines[index].strokeColor = HexColor(color)
        plot.lines[index].strokeWidth = 3
        figure.add(String(400 + index * 75, 252, policy.title(), fillColor=HexColor(color)))
    figure.add(String(50, 252, "Unique confirmations / simulated second"))
    figure.add(plot)
    figure.add(String(200, 43, "Offered booking requests / simulated second"))
    figure.add(String(40, 15, "3 seconds of arrivals. Both policies use the same 12-second observation window."))
    renderSVG.drawToFile(figure, str(OUTPUT / "goodput.svg"))


if __name__ == "__main__":
    main()
