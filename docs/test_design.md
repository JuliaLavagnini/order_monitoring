# End-to-end fault test

This is the test I care about most in the project. The replayer injects duplicate, late and missing events on purpose, and this test checks that the pipeline handles every one of them, with no faults missed and nothing flagged that shouldn't be.

## The faults

The replayer adds these on top of the real Olist events, at rates set in config. Every fault it injects is written to a manifest, which is the ground truth the test checks against.

| Fault | What the replayer does | What the pipeline should do |
|---|---|---|
| Duplicate | Sends an event a second time with the same `event_id` | Keep one copy in silver |
| Late | Holds an event back and sends it after later events for the same order | Order the order's history by event time, not arrival time, so the final state is the same as if it had arrived on time |
| Missing payment | Drops `PAYMENT_COMPLETED`, so `SHIPPED` arrives with no payment | Flag the order as `shipped_without_payment` |
| Missing shipment | Drops `SHIPPED` and `DELIVERED` from a paid order, so nothing arrives after the payment | Flag the order as stuck once the seller's deadline has passed |

The pipeline never reads the `is_injected_fault` column. It's there for the test and for debugging, and the pipeline has to work without it.

## Why I don't compare the output with the manifest directly

The real data already has anomalies of its own. When I profiled Olist I found 14 orders that reached the carrier with no approval timestamp, which looks exactly like an injected missing payment. I also found 619 paid orders that never shipped and have no status explaining why. If the test compared pipeline output with the manifest directly, those real cases would look like false positives and the test could never pass.

## Baseline and diff

So the test replays the same orders twice:

1. Run A has every fault rate set to 0. This is the baseline.
2. Run B uses the same seed and the same sample of orders, with faults switched on.

The pipeline runs on each into separate schemas. Anything in B that isn't in A must have come from an injected fault, and it has to match the manifest exactly.

Run A is useful in its own right too. Its output is the list of orders that got stuck in the real data, which I report separately from the injected faults.

## Rules that keep the result deterministic

Event IDs are a UUID5 of `order_id` and `event_type`, so the same event gets the same ID in both runs. Without that, I couldn't match rows between A and B.

Whether an order is stuck depends on what time it is. Both runs are evaluated at a fixed point on the replay clock (the time of the last event in the replay, which faults never change) and never at the wall clock time, otherwise the result would change depending on when I ran the test.

Each order gets at most one fault. If an order were both late and missing its payment, working out the expected output would mean reasoning about how two faults interact, and a failing test would be hard to read. With one fault per order, each fault has one expected effect.

Missing faults only target payment and shipment, because those are the two places where the expected effect is clear. A missing shipment also drops `DELIVERED`. If it didn't, the order would be delivered with no shipment, which is a different anomaly with a different expected result.

Faults are injected after the real events are placed on the replay clock, and they never change an event's `event_time`, only when the replayer sends it. A duplicate is sent between 0.5 and 5 replay seconds after the original. A late event is sent between 30 and 300 replay seconds after the last event of its order. So every event that exists in both runs has exactly the same ID and the same `event_time` in A and in B.

## What the test asserts

Every check is exact. A single extra flag or a single missed fault fails the test.

| Fault | Assertion |
|---|---|
| Duplicate | Bronze row count in B equals bronze in A plus the duplicates in the manifest minus the events the manifest says were dropped, and silver `order_events` in B equals A row for row by `event_id` for every order without a missing fault |
| Late | Every late-faulted order has the same final `order_state` in B as in A, and none of them is in B's SLA breaches unless it is also in A's |
| Missing payment | The orders flagged `shipped_without_payment` in B but not in A are exactly the manifest's missing-payment orders |
| Missing shipment | The orders in `stuck_orders` in B but not in A are exactly the manifest's missing-shipment orders whose deadline has passed by the evaluation time |
| Everything else | Silver and gold are identical between A and B for every order without a fault |
| Anomalies | Every anomaly in `gold.order_anomalies` for A is also in B, and everything B adds is on an order with a missing event |

## Where it runs

The test is `tests/test_end_to_end.py`. It runs in CI on every push, with local PySpark and Delta, on a sample of 5,000 orders.

It uses the real replayer code to build both runs and the same pipeline functions the Databricks notebooks call. Two things are simulated, because CI has no SQL Server or Databricks. A row's arrival time is the time the replayer would send it, and the rows are cut into 8 landing files by arrival time, the way the exporter cuts them by watermark. Each file then goes through bronze, silver and `order_state` as one incremental run, so late events really do arrive in a later run than the rest of their order. Gold is evaluated once at the end.

The parts the test simulates were checked separately: the same 5,000-order faulted run went through the real SQL Server, the exporter and Auto Loader in Databricks, and every layer matched the expected counts.

## What it doesn't cover

The test checks the final state after everything has arrived. While a late `SHIPPED` event is still held back, the order can show as stuck for a while and then clear once the event arrives. I think that's the correct behaviour for a monitor, but the test doesn't check how long the false alarm lasts.

A duplicate here always has the same content as the original. A resend with the same `event_id` and different content is a different problem (which version wins), and this test doesn't cover it.

Combinations of faults on the same order are excluded on purpose, as explained above.

## Results

From the test run on 2026-12-14: 5,000 orders, seed 42, evaluated at the end of the replay. These are for the 5,000-order sample, not the full dataset.

| | Count |
|---|---|
| Orders replayed | 5,000 |
| Duplicates injected / caught | 100 / 100 |
| Late events injected / handled | 100 / 100 |
| Missing payments injected / flagged | 50 / 50 |
| Missing shipments injected / flagged as stuck | 50 / 50 |
| Genuinely stuck orders found in the baseline | 80 |

Every assertion above passed exactly. Bronze received 19,720 rows in the faulted run against 19,770 in the baseline, and silver kept 19,620 events, which is the baseline minus the 150 events the replayer dropped on purpose.

The pipeline can't tell an injected fault from a real problem, and it shouldn't be able to. So the real anomalies come from run A, which has no faults. In the sample, `gold.order_anomalies` for A has 80 stuck orders and 63 orders whose timestamps are out of order (for example a carrier date before the payment approval). Run B has the same 143 plus the 50 orders flagged as shipped without payment and the 50 extra stuck orders, all of them injected.

As an outside check I compared the 80 stuck orders with the `order_status` Olist itself gives them, which the pipeline never sees. None of them is marked as shipped or delivered: 25 are unavailable, 24 canceled, 19 invoiced and 12 processing.
