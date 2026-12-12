# Distributed Beauty Salon Booking System

If two customers try to book the same stylist at 10 a.m. and the booking server crashes, which appointment should the salon honor? This project grew out of the online beauty booking platforms back in my hometown. It simulates a shared booking service for **5,000 salons** and tests whether a confirmation still holds after message loss, leader crashes, and network partitions.

The simulator runs locally in Python. A seed controls the workload and network events so a failure can be replayed. [Watch the recorded failure and recovery demo](artifacts/chaos-demo.gif).

## Run the project

Use Python 3.10 or newer. From a terminal on macOS or Linux, run:

```sh
git clone https://github.com/galiya19/salon-booking-distributed.git
cd salon-booking-distributed
python3 -m venv .venv
source .venv/bin/activate
python -m pip install pytest
python -m pytest -q
python chaos_demo.py
```

The live dashboard uses the Python standard library. In the default demo, bookings keep arriving while a leader crashes, a second group loses quorum, and network message loss rises to 25%. Watch the **term** change when a replacement leader is elected. The **commit index** shows how far each replica has committed its log. During the partition, the isolated group's commit indexes stall while other groups continue processing requests.

To try overlapping random failures or run a larger batch workload:

```sh
python chaos_demo.py --chaos random --seed 7 --duration 2000
python distributed_load.py
```

Here, `--duration` sets the random fault window in simulated milliseconds. The demo continues through recovery. The batch workload sends 10,000 requests across five groups of five replicas with 30% message loss.

## What a confirmation means

Each salon has one specialist per procedure. Two haircuts at the same salon cannot overlap, but a haircut and a manicure can. Appointments must fit between 09:00 and 18:00. One appointment can start the minute another ends. Cancelling an appointment frees its slot.

The service routes each salon to a Raft group using `salon_id % num_groups`. All commands for that salon pass through the same replicated log. Its leader commits a new booking with a majority, applies the calendar rules, and returns the result. If two requests compete for one slot, log order determines which gets it.

**The design is CP per group.** In a group of three, two replicas can elect a leader and commit new bookings. A replica isolated on its own cannot confirm a new booking. Salons assigned to other groups with reachable majorities can keep serving customers. Fresh booking lookups also go through the log. The crash model preserves the replica's log, term, and vote in simulated memory across restarts.

### When the reply gets lost

A booking can commit just before its confirmation message drops. Once retries run out, the client marks the request **in doubt**. It can call `client.query_booking(original_request_id, salon_id)` using the request ID it already knows. The lookup reports confirmed, cancelled, rejected, or unknown. Unknown means the original request had no recorded outcome at the point the lookup committed. It does not promise that the request will never commit: a delayed copy can still arrive and commit afterwards ([test](tests/test_booking_recovery.py)). That is why the client resubmits its saved command with the **same** ID instead of giving up or picking a new one. The state machine remembers completed requests, so whichever copy commits first is the only one that takes effect. A lookup of a cancellation request reports cancelled once the cancellation has been applied.

A request ID belongs to the first command that used it at that salon. A retry must resend exactly the same command. If a different command arrives with an ID that is already taken, for example from another customer, it is rejected with `request_id_conflict` instead of receiving someone else's confirmation.

After healing, the demo resolves the uncertain bookings and checks three things: the replicas in each group converge, every acknowledged booking survives, and no confirmed appointments overlap. The test suite also checks recovery across ten random chaos seeds. [Recovery tests](tests/test_booking_recovery.py).

## How the service behaves under load

The load sweep varies the offered rate from 100 to 800 requests per simulated second. Each group has three replicas, and each leader has one worker taking 5 simulated milliseconds per admitted client request. That gives a single leader capacity for about 200 such requests per second. Popular salons attract more traffic, so some groups fill up sooner than others. With five groups, `salon_id % 5` sends about 26% of the requests to group 0, which is slightly more than one leader can handle at 800 offered requests per second.

The capacity is a parameter of the model, not a measurement of real hardware. Only admitted client requests cost service time. Raft messages, applying the log, answering a retry from the stored result, coalescing a duplicate and replying `busy` cost nothing. A real server spends some CPU even on a rejection, so the simulator is kinder to overload than reality.

At **800 offered requests per second**, the median measurements across three seeds were:

| Raft groups | Replies per simulated second | p95 response time |
| ---: | ---: | ---: |
| 1 | 198.7 | 9,903 ms |
| 3 | 594.3 | 2,068 ms |
| 5 | 778.3 | 190 ms |

Throughput counts replies during three seconds of arrivals, including business rejections such as an occupied slot. Latency runs from submission to reply and includes time spent draining the backlog. That is why a request can take longer than the arrival window. The data also records how many requests remained in doubt and a second p95 that assigns unanswered requests the full run duration. These measurements use the simulator's clock. [Load graph](artifacts/load-sweep.svg) · [Per-run measurements](artifacts/load-sweep.csv).

### How much work produces a booking?

A client waiting in a queue can time out and send another copy of a request that is already there. Leaders now coalesce duplicates and limit queued or uncommitted work to 64 requests. A full leader replies with a retryable busy result. Clients use bounded backoff with seeded jitter and follow leader hints from followers.

The goodput experiment counts **unique confirmed bookings per simulated second**. At 800 offered requests per second with one group, median goodput rose from **93.0 to 169.6** across three seeds. Both policies used a 200 ms initial timeout, three seconds of arrivals, and a 12-second observation window. The comparison uses measurements saved before the overload changes. [Goodput graph](artifacts/goodput.svg) · [Before-and-after measurements](artifacts/goodput.csv) · [Original baseline](artifacts/goodput-before.csv).

Two cautions about this comparison. "Before" and "after" are two versions of the code that differ in four ways at once: duplicate coalescing, the 64-request limit, backoff with jitter, and leader hints. The improvement belongs to the combination. Also, 12 seconds at about 200 requests per second allows at most 2,400 replies, and "after" reaches about 2,394, so the window itself caps the result.

To separate the client's part, `retry_experiment.py` keeps the current server and the same 2,400 requests and changes only the retry settings (median of three seeds):

| Retry setting | Replies | Confirmed | Client sends per request | In doubt after 12 s |
| --- | ---: | ---: | ---: | ---: |
| 400 ms timeout, backoff | 2,389 | 2,030 | 8.6 | 0 |
| 200 ms timeout, backoff (default) | 2,394 | 2,035 | 14.7 | 0 |
| 50 ms timeout, backoff | 1,346 | 1,163 | 29.6 | 1,054 |
| 200 ms timeout, fixed delay | 1,604 | 1,394 | 26.7 | 796 |
| 50 ms timeout, fixed delay | 926 | 817 | 34.1 | 1,474 |

Impatient clients send up to four times as many messages and confirm far fewer bookings. In this model the server does not waste work on duplicates, so the loss comes mostly from clients using up their retry budget before the backlog drains and ending in doubt. [Per-run data](artifacts/retry-configs.csv).

## Message loss, chaos and failure isolation

`loss_experiment.py` repeats the 5,000-salon workload from `distributed_load.py` (unlimited leader capacity) at increasing loss, then stops the loss and looks up every request left in doubt:

| Message loss | Answered before lookups | Client sends per request | p95 response time |
| ---: | ---: | ---: | ---: |
| 0% | 100% | 1.05 | 28 ms |
| 10% | 100% | 1.6 | 114–127 ms |
| 30% | 100% | 4.0 | 954–1,007 ms |
| 50% | 94.2–95.4% | 13.5 | about 3.9 s |
| 60% | 54.4–59.0% | 28 | about 5.1 s |
| 70% | 6.2–8.1% | 39 | about 5.5 s |

In every run the lookups resolved all in-doubt requests. There were no double bookings, every acknowledged booking reached every replica, and the replicas became identical once the loss stopped. Safety held at every level of loss while progress collapsed between 50% and 70%. [Per-run data](artifacts/loss-sweep.csv).

`chaos_sweep.py` runs the random chaos scenario for 50 seeds with 40 salons and 30 seeds with 5,000 salons. All 80 passed the same checks as the recovery tests. The 4,498 in-doubt requests were reconciled into 3,898 confirmed and 600 rejected bookings, and 2,928 of them were unknown at lookup and were resubmitted. [Per-seed data](artifacts/chaos-sweep.csv).

`isolation_experiment.py` takes away group 0's majority for two seconds, by crashing two replicas or by cutting its links. Group 0 answered 31 of its 159 requests within 500 ms, while the other four groups answered all of theirs with the usual median of about 21 ms. [Per-group data](artifacts/isolation.csv).

## Reproduce the figures and recording

```sh
python -m pip install reportlab "Pillow>=10.1"
python load_experiment.py
python goodput_experiment.py
python chaos_demo.py --seed 7 --record artifacts/chaos-demo.gif
```

The newer experiments use only the standard library and each write one CSV to `artifacts/`:

```sh
python loss_experiment.py        # about 30 s
python retry_experiment.py       # about 7 s
python chaos_sweep.py            # about 6 s
python isolation_experiment.py   # about 1 s
```

All results use the simulator's clock. The running times above are wall-clock times on a laptop.

For a smaller example, `python demo.py` shows one salon through a crash and recovery, and `python multi_demo.py` shows how four salons route to two groups. Use `python check_replicas.py` to inspect each replica's calendar after a single booking. The single-process reference workload lives in `runload.py`. [Earlier project demo on Loom](https://www.loom.com/share/e65f82ec3c2f447e8b9d0b91c7be7eb4).
