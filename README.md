# Order monitoring pipeline

[![tests](https://github.com/JuliaLavagnini/order_monitoring/actions/workflows/ci.yml/badge.svg)](https://github.com/JuliaLavagnini/order_monitoring/actions/workflows/ci.yml)

A near real-time pipeline that finds e-commerce orders where payment has gone through but nothing has shipped by the seller's deadline. A support team could use the list to contact a customer before they give up on the order.

I replay the Olist Brazilian E-Commerce dataset as a stream of order events, inject duplicate, late and missing events on purpose, and test that the pipeline handles each of them. So far it runs on Python, SQL Server, Databricks and Delta Lake. Moving it to Azure (Azure SQL, Azure Data Factory and Azure Databricks) is the next step, then a Power BI report on the gold tables. Until then a small Python exporter does the job Data Factory will do.

## Results

The two main numbers come from two different runs, and I keep them apart on purpose.

### Real stuck orders

I replayed all 99,441 Olist orders (392,856 events) with no faults and ran every layer in Databricks. The pipeline found 1,635 orders that were paid but never handed to a carrier by their deadline. For 1,007 of them the deadline is the seller's `shipping_limit_date`. The other 628 have no items in the dataset, so there is no seller deadline and I use a fallback of 6 days after payment.

The pipeline never sees Olist's own `order_status`, so I used it afterwards as a check. Of the 1,635 orders, 609 are marked unavailable, 408 canceled, 314 invoiced, 301 processing, 2 approved and 1 delivered (that one has no carrier date and no delivery date in the data). Olist has no cancellation timestamp, so in the event stream a cancelled order looks exactly like one a seller forgot about. I count them as stuck on purpose, because a support team watching the events at the time couldn't have known either.

The same run found 8,863 orders that reached the carrier after the deadline (median 24 hours late), 14 orders with a carrier date but no payment approval, 1 delivered with no carrier date, and 1,382 orders whose timestamps are out of order, for example handed to the carrier before the payment was approved.

### Injected faults

The end-to-end test replays a sample of 5,000 orders twice, once clean and once with faults, and checks that the difference matches the list of faults the replayer wrote down. Every check passed exactly.

| Fault | Injected | Handled |
|---|---|---|
| Duplicate event | 100 | 100 removed |
| Late event | 100 | 100 put back in order |
| Missing payment | 50 | 50 flagged as shipped without payment |
| Missing shipment | 50 | 50 flagged as stuck |

How the test works, and what it doesn't cover, is in [docs/test_design.md](docs/test_design.md).

I built and measured all of this in Databricks Free Edition. None of these numbers come from Azure yet. Every count above was also checked against a separate pandas calculation straight from SQL Server, and they matched.

## How it works

```
Olist CSVs -> replayer (Python) -> SQL Server, dbo.order_events (append only)
                                        |
                                        v  exporter: incremental copy with a watermark on inserted_at
                                  Parquet landing files
                                        |
                                        v  Databricks notebooks, Auto Loader with availableNow
              bronze.order_events_raw -> silver.order_events -> silver.order_state
                                                                    |
                                                                    v
               gold.stuck_orders, gold.sla_breaches, gold.order_anomalies, gold.order_metrics_15min
```

The source is an append-only events table rather than an `orders` table with an `updated_at` column. An `orders` table only keeps the latest state, so duplicates and late events would disappear before the pipeline saw them. Keeping every event is closer to how a real at-least-once source behaves, and it gives the pipeline something to get wrong.

The replayer turns each Olist timestamp into an event (order created, payment completed, shipped, delivered) and moves it onto a compressed clock, so two years of orders replay in about four and a half hours. Event IDs are a UUID5 of the order ID and event type, so replaying the same order always gives the same IDs.

| Table | What it holds |
|---|---|
| `bronze.order_events_raw` | Every row exactly as it arrived, duplicates included |
| `silver.order_events` | One row per `event_id`. Deduplicated with a Delta `MERGE` that only inserts, so the first copy wins and re-running a batch changes nothing |
| `silver.order_state` | One row per order, rebuilt from all its events whenever a new one arrives, ordered by event time rather than arrival time, so a late event corrects the state |
| `gold.stuck_orders` | Paid orders with no shipment once their deadline has passed |
| `gold.sla_breaches` | Every order that missed its deadline and how long it waited, including the ones still waiting |
| `gold.order_anomalies` | One row per order and problem: stuck, shipped without payment, delivered without shipment, timestamps out of order |
| `gold.order_metrics_15min` | Counts per 15-minute window of the replay clock, the backlog at the end of each window and the share of orders paid in it that shipped late |

Gold is rebuilt from silver on every run and evaluated at a fixed time on the replay clock, not the wall clock. Whether an order is stuck depends on when you ask, and a fixed time makes the result repeatable.

I used MERGE for deduplication instead of `dropDuplicatesWithinWatermark`. The watermark version only remembers IDs for a limited time, so a duplicate that arrives very late would get through.

Databricks Free Edition is serverless only and doesn't support continuous streaming triggers. Each notebook uses `trigger(availableNow=True)`: it processes whatever is new since the last run and then stops. Run on a schedule, that is near real-time in minutes, not true streaming.

## Data

The source data is the [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) from Kaggle, published by Olist. The `dataset/` folder holds the four files the pipeline uses: orders, order items, customers and payments. They are redistributed unchanged under the dataset's licence, CC BY-NC-SA 4.0, for non-commercial use. The other files in the original dataset are left out.

## Tests

There are 79 tests, run on every push to `main` and on every pull request (see the badge above). Most use a few hand-made orders shaped like Olist rows rather than the real dataset, so each test checks one rule: the replayer's events and faults, the exporter's watermark, deduplication, the order state, and each gold table. The Spark tests run on local PySpark with Delta and need Java; without it they are skipped.

The test that matters most is the end-to-end fault test, described in the Results section above and in [docs/test_design.md](docs/test_design.md).

To run them locally:

```
pip install -r requirements-test.txt
pytest
```

## Running it locally

You need Python 3.11 or newer and Docker.

1. Install the dependencies with `pip install -r requirements-dev.txt`, ideally in a virtual environment.
2. Copy `.env.example` to `.env` and set `MSSQL_SA_PASSWORD` to a strong password of your own.
3. Start SQL Server with `docker compose up -d`.
4. Create the database, the events table and the export watermark table:

   ```
   docker exec order-monitoring-sql sh -c '/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -C -b -i /sql/001_create_database.sql'
   docker exec order-monitoring-sql sh -c '/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -C -b -d order_monitoring -i /sql/002_create_order_events.sql'
   docker exec order-monitoring-sql sh -c '/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -C -b -d order_monitoring -i /sql/003_create_export_watermark.sql'
   ```

5. Replay a sample of 1,000 orders into the table:

   ```
   python -m replayer --mode bulk --sample 1000 --reset
   ```

   `--mode paced` sends each event when the compressed replay clock reaches it, which is the version that behaves like a live stream. Settings such as the compression factor are in `config.toml`.

6. Export the new rows to a Parquet file in `output/landing/order_events/`:

   ```
   python -m exporter
   ```

   Each run exports only the rows inserted since the last run, using a watermark stored in the database. This is the same pattern Azure Data Factory will run in the cloud version. With a paced replay, `python -m exporter --every 60` exports once a minute.

7. Run the pipeline in Databricks. Link the repo to the workspace as a Git folder, run `databricks/00_setup.sql` once in the SQL editor, and upload the Parquet file to `/Volumes/workspace/order_monitoring/landing/order_events/`. Then run the notebooks `01_bronze`, `02_silver_events`, `03_silver_order_state` and `04_gold` in that order. The catalog is a notebook parameter (default `workspace`, the one Free Edition creates). `04_gold` also takes `as_of`, and when it is empty it uses the latest event time in silver.

   To start again from nothing, `databricks/90_reset.py` drops every table and deletes the checkpoints and landing files. It only runs with the parameter `confirm` set to `reset`.
