"""Replay a seeded failure scenario while bookings continue arriving."""
import argparse
from pathlib import Path
import random
import sys
import time

from salonbook.chaos import ChaosMonkey
from salonbook.harness import build_multi_cluster
from salonbook.loadgen import check_group_consistency, count_distributed_double_bookings, generate_requests
from salonbook.metrics import MetricsSampler, acknowledged_bookings_survive


def schedule_chaos(sim, groups, seed):
    """Set up the scripted failures and return the event log that fills as they happen."""
    rng = random.Random(seed)
    crash_group, partition_group = rng.sample(list(groups), 2)
    events = []
    down = []

    def crash_leader():
        leader = next((r for r in groups[crash_group] if r.is_leader and not r.crashed), None)
        if leader is None:
            events.append(f"{sim.now} ms   group {crash_group} has no live leader to crash")
            return
        leader.crash()
        down.append(leader)
        events.append(f"{sim.now} ms   {leader.id} crashed")

    def split_group():
        replicas = groups[partition_group]
        for index, replica in enumerate(replicas):
            sim.partition([replica.id], [other.id for other in replicas[index + 1:]])
        sim.drop_prob = 0.25
        events.append(f"{sim.now} ms   group {partition_group} fully partitioned; 25% network loss")

    def recover():
        sim.heal()
        sim.drop_prob = 0
        for replica in down:
            replica.recover()
        events.append(f"{sim.now} ms   links healed, nodes restarted, loss reset to 0%")

    sim.schedule(400, crash_leader)
    sim.schedule(500, split_group)
    sim.schedule(1600, recover)
    return events


def render(sample, events, num_salons):
    delay = sample["p95"]
    lines = [
        f"BOOKING SERVICE    {sample['time']:5d} ms simulated    |    {num_salons:,} salons",
        "",
        f"Replies/s {sample['rate']:5.0f}     p95 {str(delay) if delay is not None else '-':>3} ms"
        f"     Pending {sample['pending']:3}     In doubt {sample['in_doubt']:3}",
        f"p95 including unanswered: {sample['p95_including_unanswered_ms']} ms (run to date)",
        f"Acknowledged bookings {sample['accepted']:3}     Survive on quorum: {sample['survive']}",
        f"Network messages     sent {sample['sent']:5}    dropped {sample['dropped']:5}"
        f"    lost to crash {sample['crash_losses']:4}",
        "",
        "Group    Replica / role / term / commit index",
    ]
    for group, replicas in sample["groups"].items():
        cells = [f"{node} {role:<9} {term:2}/{commit:<3}" for node, role, term, commit in replicas]
        lines.append(f"  {group}      " + "   ".join(cells))
    return "\n".join(lines + ["", "Event log", *events[-7:]])


def frames(seed, chaos="scripted", duration=1600, num_salons=5000):
    """Run the demo and yield one screen of dashboard text at a time."""
    sim, groups, client = build_multi_cluster(num_salons=num_salons, num_groups=3, seed=seed, service_ms=2)
    sim.run(300)
    client.max_attempts = 8
    sampler = MetricsSampler(sim, groups, client)
    if chaos == "random":
        events = ChaosMonkey(sim, groups, seed).schedule(duration)
    else:
        events = schedule_chaos(sim, groups, seed)
        duration = 1600
    requests = generate_requests(num_salons, (duration + 880) // 4, seed=seed, retry_prob=0)
    for index, request in enumerate(requests):
        sim.schedule(index * 4, lambda request=request: client.submit(request))

    leaders = {}
    for tick in range(400, duration + 1901, 100):
        sim.run(tick)
        sample = sampler.sample()
        for group, replicas in sample["groups"].items():
            for node, role, term, _ in replicas:
                if role == "leader" and term > leaders.get(group, 0):
                    events.append(f"{tick} ms   observed {node} as leader in term {term}")
                    leaders[group] = term
        if not sample["survive"]:
            raise AssertionError(f"Acknowledged booking lost at {tick} ms")
        yield render(sample, events, num_salons)

    # After healing, finish outstanding retries before querying the remaining bookings.
    while client.pending:
        sim.run(sim.now + 50)
    confirmed = rejected = resubmitted = 0
    for salon, original in sorted(client.in_doubt):
        lookup = client.query_booking(original, salon)
        while client.pending:
            sim.run(sim.now + 50)
        if lookup not in client.results or (salon, original) in client.in_doubt:
            raise RuntimeError("Reconciliation failed after network recovery")
        resubmitted += client.results[lookup].status == "unknown"
        if client.results[(salon, original)].ok:
            confirmed += 1
        else:
            rejected += 1
    events.append(f"Reconciled: {confirmed} confirmed, {rejected} rejected, {resubmitted} unknown->resubmitted")
    sim.run(sim.now + 200)
    if not (all(check_group_consistency(groups).values())
            and acknowledged_bookings_survive(groups, client, recovered=True)
            and count_distributed_double_bookings(groups) == 0):
        raise AssertionError("Recovered replicas failed the final safety checks")
    events.append("All replicas agree; all acknowledgments survived; zero overlaps")
    yield render(sampler.sample(), events, num_salons)


def record_gif(frames, path):
    from PIL import Image, ImageDraw, ImageFont

    for name in ("DejaVuSansMono.ttf", "Menlo.ttc", "cour.ttf"):
        try:
            font = ImageFont.truetype(name, 18)
            break
        except OSError:
            continue
    else:
        font = ImageFont.load_default(size=18)

    images = []
    for frame in frames:
        image = Image.new("RGB", (1024, 540), "#142338")
        draw = ImageDraw.Draw(image)
        for row, line in enumerate(frame.splitlines()):
            color = "#8ee5cf" if row == 0 else "#ecf4ff"
            draw.text((20, 12 + row * 25), line, font=font, fill=color)
        images.append(image)
    path.parent.mkdir(parents=True, exist_ok=True)
    images[0].save(path, save_all=True, append_images=images[1:], loop=0,
                   duration=[500] * (len(images) - 1) + [2200], optimize=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--record", type=Path, help="save the dashboard replay as an animated GIF")
    parser.add_argument("--chaos", choices=("scripted", "random"), default="scripted")
    parser.add_argument("--duration", type=int, default=1600, help="random fault window in simulated ms")
    parser.add_argument("--salons", type=int, default=5000)
    args = parser.parse_args()
    dashboard = frames(args.seed, args.chaos, args.duration, args.salons)
    if args.record:
        record_gif(dashboard, args.record)
    else:
        for frame in dashboard:
            print(("\033[2J\033[H" if sys.stdout.isatty() else "") + frame, flush=True)
            if sys.stdout.isatty():
                time.sleep(0.5)
