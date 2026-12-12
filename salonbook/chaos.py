"""Seeded overlapping faults for a fresh simulation cluster."""
import random


class ChaosMonkey:
    """Use a seed to replay the same mix of crashes and network problems."""
    def __init__(self, sim, groups, seed):
        self.sim = sim
        self.groups = list(groups.values())
        self.replicas = [r for group in self.groups for r in group]
        self.rng = random.Random(seed)
        self.events = []

    def note(self, message):
        self.events.append(f"{self.sim.now} ms   {message}")

    def schedule(self, duration):
        """Schedule failures over the next duration milliseconds of simulated time."""
        if duration < 1:
            raise ValueError("duration must be positive")
        end = self.sim.now + duration
        interval = max(1, min(200, duration // 8))
        faults = ["leader", "follower", "group split", "subset split", "loss"]
        for index in range(max(5, duration // interval)):
            if index % len(faults) == 0:
                self.rng.shuffle(faults)
            fault = faults[index % len(faults)]
            delay = min(duration - 1, index * interval + self.rng.randrange(interval))
            self.sim.schedule(delay, lambda kind=fault: self.inject(kind, interval, end))
        self.sim.schedule(duration, self.heal)
        return self.events

    def inject(self, kind, interval, end):
        """Crash a replica, split the network, or change how often messages get lost."""
        if kind in ("leader", "follower"):
            candidates = [r for r in self.replicas if not r.crashed and r.role == kind]
            if candidates:
                node = self.rng.choice(candidates)
                node.crash()
                self.note(f"{kind} {node.id} crashed")
                down_time = self.rng.randint(2 * interval, 5 * interval)
                if self.sim.now + down_time < end:
                    self.sim.schedule(down_time, lambda: self.recover(node))
        elif kind == "loss":
            self.sim.drop_prob = self.rng.choice((0.15, 0.30, 0.50))
            self.note(f"network loss {self.sim.drop_prob:.0%}")
        else:
            pool = self.rng.choice(self.groups) if kind == "group split" else self.replicas
            if len(pool) < 2:
                return
            nodes = self.rng.sample([r.id for r in pool], len(pool))
            cut = self.rng.randrange(1, len(nodes))
            self.sim.partition(nodes[:cut], nodes[cut:])
            self.note(f"{kind}: {','.join(nodes[:cut])} isolated from {','.join(nodes[cut:])}")

    def recover(self, node):
        node.recover()
        self.note(f"{node.id} recovered")

    def heal(self):
        """Reconnect all replicas, stop message loss, and restart crashed replicas."""
        self.sim.heal()
        self.sim.drop_prob = 0
        for node in self.replicas:
            if node.crashed:
                self.recover(node)
        self.note("all links healed and loss reset")
