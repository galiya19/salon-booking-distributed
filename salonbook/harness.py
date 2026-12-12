from .replica import ReplicaNode
from .sim import Simulation
from .simclient import SimClient
from .cluster import Router

def build_cluster(seed=1, drop_prob=0.0, num_replicas=3, timeout=50):
    sim = Simulation(seed=seed, drop_prob=drop_prob)
    ids = [f"r{i}" for i in range(num_replicas)]
    replicas = []
    for rid in ids:
        peers = [x for x in ids if x != rid]
        rep = ReplicaNode(rid, peers)
        sim.add_node(rep)
        replicas.append(rep)
    client = SimClient("client", leader_id=ids[0], timeout=timeout, replica_ids=ids)
    sim.add_node(client)
    return sim, replicas, client


def submit_all(sim, client, commands, spacing=5):
    for i, cmd in enumerate(commands):
        sim.schedule(i * spacing, lambda c=cmd: client.submit(c))


def build_multi_cluster(num_salons=10, num_groups=2,
                        num_replicas=3, seed=1,
                        drop_prob=0.0, timeout=50, service_ms=0):

    if num_salons < 1 or num_groups < 1 or num_replicas < 1:
        raise ValueError("Cluster sizes must be positive")

    sim = Simulation(seed=seed, drop_prob=drop_prob)
    router = Router(num_groups)

    groups = {}
    salon_groups = {}

    for group_id in range(num_groups):
        salon_groups[group_id] = []

    # Assign each salon to a group
    for salon_id in range(num_salons):
        group_id = router.group_for(salon_id)
        salon_groups[group_id].append(salon_id)

    # Create replicas for each group
    for group_id in range(num_groups):
        ids = []

        for i in range(num_replicas):
            ids.append(f"g{group_id}r{i}")

        replicas = []

        for rid in ids:
            peers = []

            for other_id in ids:
                if other_id != rid:
                    peers.append(other_id)

            rep = ReplicaNode(
                rid, peers, salon_groups[group_id], service_ms=service_ms
            )

            sim.add_node(rep)
            replicas.append(rep)

        groups[group_id] = replicas

    # Store the replica IDs for client routing
    group_replica_ids = {}

    for group_id in groups:
        group_replica_ids[group_id] = []

        for rep in groups[group_id]:
            group_replica_ids[group_id].append(rep.id)

    client = SimClient(
        "client",
        leader_id=groups[0][0].id,
        timeout=timeout,
        router=router,
        group_replica_ids=group_replica_ids,
        num_salons=num_salons
    )

    sim.add_node(client)

    return sim, groups, client