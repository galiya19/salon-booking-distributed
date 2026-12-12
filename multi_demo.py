from salonbook.harness import build_multi_cluster
from salonbook.view import print_groups, print_bookings
from salonbook.types import Book, Customer, Procedure
from salonbook.cluster import Envelope

sim, groups, client = build_multi_cluster(
    num_salons=4,
    num_groups=2,
    num_replicas=3
)

sim.run(500)

print_groups(sim, groups, "After leader election")

customer = Customer("Alice", "123", "alice@example.com")

for salon_id in range(4):
    booking = Book(
        "req1",
        Procedure.MANICURE,
        540,
        customer
    )

    client.submit(Envelope(salon_id, booking))

sim.run(1500)

print_groups(sim, groups, "After bookings")

print_bookings(groups[0][0])