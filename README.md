# Order monitoring pipeline

[![tests](https://github.com/JuliaLavagnini/order_monitoring/actions/workflows/ci.yml/badge.svg)](https://github.com/JuliaLavagnini/order_monitoring/actions/workflows/ci.yml)

A near real-time pipeline that finds e-commerce orders where payment has gone through but nothing has shipped by the seller's deadline.

I replay the Olist Brazilian E-Commerce dataset as a stream of order events, inject duplicate, late and missing events on purpose, and test that the pipeline handles each of them. The stack is Python, Azure SQL, Azure Data Factory, Databricks and Delta Lake.

This is a work in progress. Results will go here once they come from real runs.

## Data

The source data is the [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) from Kaggle, published by Olist. The `dataset/` folder holds the four files the pipeline uses: orders, order items, customers and payments. They are redistributed unchanged under the dataset's licence, CC BY-NC-SA 4.0, for non-commercial use. The other files in the original dataset are left out.

## Tests

Unit tests run on every push to `main` and on every pull request (see the badge above). They use a few hand-made orders shaped like Olist rows rather than the real dataset, so each test checks one rule and runs in about a second. At the moment they cover the replayer: how orders become events, the compressed clock, replay order and sampling.

The test that matters most is the end-to-end fault test, which checks the pipeline against every duplicate, late and missing event the replayer injects. Its design is in [docs/test_design.md](docs/test_design.md).

To run the unit tests locally:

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
