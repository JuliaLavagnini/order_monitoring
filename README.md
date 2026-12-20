# Order monitoring pipeline

[![tests](https://github.com/JuliaLavagnini/order_monitoring/actions/workflows/ci.yml/badge.svg)](https://github.com/JuliaLavagnini/order_monitoring/actions/workflows/ci.yml)

## The problem

An online marketplace takes the customer's payment straight away, then relies on each seller to hand the item to a carrier by a deadline. When a seller misses it, nobody notices until the customer complains or asks for a refund, and by then the sale is usually lost.

The support team wants a list of orders that have been paid for but not handed to a carrier by the seller's deadline, updated every few minutes, so they can chase the seller or contact the customer first. The list has to be right. Like most event sources, the order system sometimes sends an event twice, sends it late or loses it. A false alarm wastes an agent's time, and a missed order loses a customer.

## What I built

A pipeline on Azure that reads order events from Azure SQL, copies the new ones every 5 minutes with Data Factory, and builds the list in Databricks with Delta Lake. In a one-hour test, an event reached the list in a median of 5 minutes (7.7 minutes at the 95th percentile).

Run on two years of real orders, it found 1,635 that were paid but never handed to a carrier on time. I also injected 300 duplicate, late and missing events, and a test checks that each one was handled correctly.

The orders come from the public Olist Brazilian E-Commerce dataset, replayed as a live stream. The duplicates, delays and gaps are injected on purpose, so the test knows exactly what the right answer is.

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

I built and measured all of this in Databricks Free Edition. Every count above was also checked against a separate pandas calculation straight from SQL Server, and they matched. The Azure version gives the same results on the same data (see below).

## Dashboard

I built a two-page Power BI report on the gold tables. It reads them from a SQL warehouse in Databricks Free Edition in Import mode, so it shows the clean full run described above, as it stood at the end of the replay.

![Overview page of the dashboard](docs/images/dashboard_overview.png)

The first page is the overview for whoever runs the support team. At the end of the replay 1,636 paid orders were still waiting for a carrier, and 1,635 of them were already past their deadline. The median stuck order was 355 days overdue and the oldest 759. Across all paid orders, 10.6% missed the seller's deadline, counting both late hand-overs and orders that never shipped.

The area chart shows how the backlog built up. The stuck part grows for most of the replay, because Olist orders that were never handed to a carrier stay stuck for good. Each point is one 15-minute window of the replay, which is about 42 days of Olist time. I added `source_window_start` and `source_window_end` to `gold.order_metrics_15min` so the charts can show Olist's own dates instead of times on the replay clock. Next to it, the late rate swings wildly at the end of 2016 because only a handful of orders were paid in those windows, so I show the number of orders paid as columns behind the line.

The second page is the work queue: every stuck order, most overdue first, with slicers for the customer's state and for whether the deadline came from the seller or from the 6-day fallback. The count and the chart follow the slicers, so an agent covering one region sees only their orders.

![Work queue page filtered to two states and seller deadlines](docs/images/dashboard_work_queue_filtered.png)

The unfiltered work queue is in [docs/images/dashboard_work_queue.png](docs/images/dashboard_work_queue.png).

Every figure on both pages matches the numbers from the pipeline run, and I checked the one that wasn't already recorded, the 1,636 awaiting shipment, with a query on the gold table. Figures that describe the backlog at a moment take the last window rather than adding windows together, and the late rate is worked out from the totals, not averaged across windows. The `.pbix` file isn't in the repo because Import mode stores the data inside it.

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

## On Azure

The same notebooks run on Azure with no code changes. Only the parts around them change: Azure SQL replaces SQL Server in Docker, Data Factory replaces my Python exporter, and a Databricks job runs the notebooks when a new file lands.

```
replayer (Python, my laptop) -> Azure SQL, dbo.order_events
                                    |
                                    v  Data Factory, every 5 minutes: Lookup -> If -> Copy -> stored procedure
                              ADLS Gen2, landing container (Parquet)
                                    |
                                    v  Databricks job, file arrival trigger, serverless
                 01_bronze -> 02_silver_events -> 03_silver_order_state -> 04_gold
```

| Resource | Setting |
|---|---|
| Azure SQL Database | Basic tier (5 DTU), Denmark East |
| Data Factory | Denmark East, system-assigned managed identity |
| Storage account | ADLS Gen2 (hierarchical namespace), LRS, Switzerland North |
| Azure Databricks | Premium workspace with Unity Catalog, serverless compute, Switzerland North |

The resources sit in two regions because of my student subscription. The free Azure SQL offer failed with `ProvisioningDisabled` in every region I tried, and SQL servers weren't available in Switzerland North at all, so the database ended up in Denmark East on the Basic tier, which costs about £4 a month. I didn't pick serverless General Purpose because the export runs every few minutes and would keep it from ever pausing.

### The export

The Data Factory pipeline does what my local exporter does. A Lookup calls `usp_get_export_window`, which reads the last watermark from `dbo.export_watermark` and works out the new upper bound: the latest `inserted_at` that is at least 5 seconds old, so a row from a transaction that is still open can't be skipped. If there are new rows, a Copy activity writes them to one Parquet file, and only after the copy succeeds does `usp_set_export_watermark` move the watermark. If the copy fails, the watermark stays put and the next run sends the same rows again. Bronze may then see a row twice, and silver's MERGE removes it. The pipeline's concurrency is 1, so two runs never read the same window at once.

The watermarks travel between activities as text (`CONVERT` style 121). Data Factory turns `DATETIME2` values into its own date type, which can lose the microseconds, and a watermark that is a few microseconds too low exports the same row again.

Nothing in the pipeline uses a password. Data Factory signs in to Azure SQL with its managed identity, as a contained database user created with `FROM EXTERNAL PROVIDER`. That user can only `SELECT` from `order_events` and run the two procedures. The procedures update the watermark table through ownership chaining, so the identity has no direct permission on it. On the storage side it has Storage Blob Data Contributor.

Data Factory writes Parquet timestamps as INT96, unlike my exporter. `scripts/check_landing_file.py` compares a landing file with the database row by row. Every row and column of the first 19,720-row file matched Azure SQL.

### Databricks

The landing container is an external volume in Unity Catalog, at the same `/Volumes/<catalog>/order_monitoring/landing/order_events` path the notebooks already read, so they didn't need any changes. Databricks reaches the storage through an access connector with Storage Blob Data Contributor on the landing container only. Unity Catalog hands compute a user delegation SAS, and requesting one is an account-level action, so the connector also needs Storage Blob Delegator on the storage account. Without it the first read failed with "Request for user delegation key is not authorized".

The job (`databricks/job_order_monitoring.yml`) runs the four notebooks in order on serverless compute. A file arrival trigger starts it when Data Factory writes a new file, and it allows one run at a time. I didn't set up storage file events, so Auto Loader and the trigger find new files by listing the folder, which is fine at this size.

The exported Data Factory pipeline is in `pipeline/adf/` as an ARM template, with my server and storage names replaced by placeholders.

### Results on Azure

I replayed the same faulted 5,000-order sample into Azure SQL and ran it through Data Factory and Azure Databricks. Every number matched the Free Edition run: 19,720 rows in bronze (19,620 distinct events), 19,620 in silver, 5,000 orders, 130 stuck orders, 394 closed and 130 open SLA breaches, and 18 metric windows.

### Latency

I measured it on 19 December 2026 with a 60-minute paced replay of the full dataset into Azure SQL, with Data Factory running every 5 minutes and the job's file arrival trigger switched on. In that hour the replayer sent 8,341 events. `databricks/91_latency.py` works out each row's timings from timestamps the pipeline already records: `inserted_at` in Azure SQL, the landing file's write time, `_ingested_at` in bronze and the commit to `gold.stuck_orders` in the Delta history.

From the insert into Azure SQL to the row showing in `gold.stuck_orders`, the median was 5.0 minutes and the 95th percentile 7.7 minutes. The fastest row took 1.5 minutes and the slowest 9.9 minutes. All 8,341 rows arrived, and each file held exactly the rows in its watermark window.

| Stage | Median | 95th percentile |
|---|---|---|
| Waiting for the next Data Factory run, plus the copy | 3.6 min | 5.7 min |
| File written to row in bronze | 15 s | 70 s |
| Bronze to gold | 52 s | 90 s |
| End to end | 5.0 min | 7.7 min |

Most of the delay is the export schedule. I chose 5 minutes to keep the number of Data Factory runs down; a shorter interval would cut the wait at the cost of more runs. Two of the Data Factory runs took almost 4 minutes, one of them for only 4 rows, so the extra time wasn't the amount of data. I haven't found the cause yet.

### Cost

Up to 18 December 2026 the whole project had cost £6.27 of my Azure credit. £5.23 of that was serverless notebooks I ran by hand while setting things up and checking results. The job runs that make up the actual pipeline cost £0.24, Azure SQL £0.09 and Data Factory £0.03. So the expensive part was me working interactively, and the scheduled pipeline itself costs very little. I keep both triggers off when I'm not using them.

## Problems I ran into

These are the ones that taught me something. Most of them didn't fail loudly, which is what made them worth writing down.

| Problem | Cause | Fix |
|---|---|---|
| Bronze loaded 0 rows and reported no error | I had uploaded the file outside `landing/order_events`, and Auto Loader treats a missing folder the same as an empty one | `01_bronze` now fails if the landing folder doesn't exist |
| Rows at the watermark boundary would have been exported twice | `inserted_at` was `DATETIME2(7)` (100 ns), but Python, Parquet and Spark keep microseconds, so a stored watermark could end up just below the last row it covered | `DATETIME2(6)` for `inserted_at` and the watermark |
| A test run in my container passed while testing nothing | `pip install` timed out inside a shell pipe, and the pipe hid the failed exit code | `set -o pipefail` and a longer pip timeout |
| The share of stuck orders per window climbed to 100% | Olist orders that never shipped stay stuck for ever, so the backlog only grows and the ratio says nothing | Replaced it with the late rate of the orders paid in each window, leaving out orders not yet decided |
| Running one cell of the reset notebook skipped its safety check | The `confirm` check sat in an earlier cell | Moved the check into the same cell as the deletes |
| Databricks couldn't read the landing files on Azure: "Request for user delegation key is not authorized" | Unity Catalog gives compute a user delegation SAS, and asking for the key needs a role on the whole storage account | Gave the access connector Storage Blob Delegator on the account, which grants no data access by itself |
| My first latency count found 2,444 rows instead of 8,341 | I grouped by `inserted_at`, and every row inserted in one statement gets the same timestamp | Grouped by `row_id`; counting the rows in each watermark window in Azure SQL showed the export had lost nothing |

## Data

The source data is the [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) from Kaggle, published by Olist. The `dataset/` folder holds the four files the pipeline uses: orders, order items, customers and payments. They are redistributed unchanged under the dataset's licence, CC BY-NC-SA 4.0, for non-commercial use. The other files in the original dataset are left out.

## Tests

There are 88 tests, run on every push to `main` and on every pull request (see the badge above). Most use a few hand-made orders shaped like Olist rows rather than the real dataset, so each test checks one rule: the replayer's events and faults, the exporter's watermark, deduplication, the order state, and each gold table. The Spark tests run on local PySpark with Delta and need Java; without it they are skipped.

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
