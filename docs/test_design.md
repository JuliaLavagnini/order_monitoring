# End-to-end fault test

This is the test I care about most in the project. The replayer injects duplicate, late and missing events on purpose, and this test checks that the pipeline handles every one of them, with no faults missed and nothing flagged that shouldn't be.

## The faults

The replayer adds these on top of the real Olist events, at rates set in config. Every fault it injects is written to a manifest, which is the ground truth the test checks against.

| Fault | What the replayer does | What the pipeline should do |
|---|---|---|
| Duplicate | Sends an event a second time with the same `event_id` | Keep one copy in silver |
| Late | Holds an event back and sends it after later events for the same order | Order the order's history by event time, not arrival time, so the final state is the same as if it had arrived on time |
| Missing payment | Drops `PAYMENT_COMPLETED`, so `SHIPPED` arrives with no payment | Flag the order as `SHIPPED_WITHOUT_PAYMENT` |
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

Whether an order is stuck depends on what time it is. Both runs are evaluated at a fixed point on the replay clock (the last event time in the replay, set in config) and never at the wall clock time, otherwise the result would change depending on when I ran the test.

Each order gets at most one fault. If an order were both late and missing its payment, working out the expected output would mean reasoning about how two faults interact, and a failing test would be hard to read. With one fault per order, each fault has one expected effect.

Missing faults only target payment and shipment, because those are the two places where the expected effect is clear. A missing shipment also drops `DELIVERED`. If it didn't, the order would be delivered with no shipment, which is a different anomaly with a different expected result.

Faults are injected after the real events are placed on the replay clock, and they never change an event's `event_time`, only when the replayer sends it. A duplicate is sent between 0.5 and 5 replay seconds after the original. A late event is sent between 30 and 300 replay seconds after the last event of its order. So every event that exists in both runs has exactly the same ID and the same `event_time` in A and in B.

## What the test asserts

Every check is exact. A single extra flag or a single missed fault fails the test.

| Fault | Assertion |
|---|---|
| Duplicate | Bronze row count in B equals bronze in A plus the duplicates in the manifest minus the events the manifest says were dropped, and silver `order_events` in B equals A row for row by `event_id` for every order without a missing fault |
| Late | Every late-faulted order has the same final `order_state` in B as in A, and none of them is in B's SLA breaches unless it is also in A's |
| Missing payment | The orders flagged `SHIPPED_WITHOUT_PAYMENT` in B but not in A are exactly the manifest's missing-payment orders |
| Missing shipment | The orders in `stuck_orders` in B but not in A are exactly the manifest's missing-shipment orders whose deadline has passed by the evaluation time |
| Everything else | Silver and gold are identical between A and B for every order without a fault |

## Where it runs

The test runs locally with PySpark and Delta on a sample of a few thousand orders, so it finishes in minutes. It is separate from the unit tests, which use a small hand-made set of orders to check one transformation at a time. The run on the full dataset is separate as well.

## What it doesn't cover

The test checks the final state after everything has arrived. While a late `SHIPPED` event is still held back, the order can show as stuck for a while and then clear once the event arrives. I think that's the correct behaviour for a monitor, but the test doesn't check how long the false alarm lasts.

A duplicate here always has the same content as the original. A resend with the same `event_id` and different content is a different problem (which version wins), and this test doesn't cover it.

Combinations of faults on the same order are excluded on purpose, as explained above.

## Results

These will come from a real run. Until then they are placeholders.

| | Count |
|---|---|
| Orders replayed | [N] |
| Duplicates injected / caught | [N] / [N] |
| Late events injected / handled | [N] / [N] |
| Missing payments injected / flagged | [N] / [N] |
| Missing shipments injected / flagged | [N] / [N] |
| Genuinely stuck orders found in the baseline | [N] |
