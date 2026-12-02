---
title: 'Project 1: sales_data_lake'
description: 'How a pandas pipeline on the Olist dataset became a warehouse-shaped project with dbt, ClickHouse and a real orchestration layer'
platform: Docker · Local
stack: Python, dbt, ClickHouse, PostgreSQL, Apache Airflow, MinIO (S3), Metabase, Docker, GitHub Actions
github: https://github.com/Kariandrrr/sales_data_lake
order: 1
---
*How a pandas pipeline on the Olist dataset became a warehouse-shaped project with dbt, ClickHouse and a real orchestration layer.*

## 1. What this is

This project started as a data pipeline and ended up as a small warehouse. The difference matters: a pipeline moves rows from one place to another, while a warehouse has layers with contracts between them, tests that fail when a contract breaks, and a shared vocabulary that a business person and an engineer can both read.

The dataset is Olist — a Brazilian marketplace dump, nine CSV files, roughly a hundred thousand orders. Small enough to run on a laptop, messy enough to be realistic: inconsistent timestamps, missing values in columns that look important, product categories in Portuguese, prices and freight stored separately from the orders they belong to.

The work went in three phases.

In the first phase I built the whole thing as a working pipeline. CSVs into Postgres, Postgres into object storage as Parquet, ClickHouse reading those Parquet files as tables it queries but does not store, transformations in pandas, dashboards in Metabase.

In the second phase I deleted the transformation half of that pipeline and rewrote it in dbt — not because pandas stopped working, but because the pandas version had three problems that no amount of careful coding would fix.

The third phase is the one most portfolio projects skip: making the thing run *repeatedly*. Bronze became daily deltas instead of full snapshots, the orchestration learned to skip work when nothing changed, and the repository got tests that run without a warehouse. That phase is where most of the interesting bugs came from, because a pipeline that runs once is never asked the hard questions.

![Architecture tree](../photos/01-architecture.png)
---

## 2. The dataset

Nine tables, and they are not all the same kind of thing. Understanding that was the first real design decision.

| Table | What it holds | Approximate rows |
|---|---|---|
| `orders` | One row per order: status, purchase date, delivery dates | 99,441 |
| `order_items` | One row per item inside an order: product, seller, price, freight | 112,650 |
| `order_payments` | One row per payment: type, installments, value | 103,886 |
| `order_reviews` | Review score and comment per order | 99,224 |
| `customers` | Customer id, zip prefix, city, state | 99,441 |
| `sellers` | Seller id, zip prefix, city, state | 3,095 |
| `products` | Product id, category name, physical dimensions | 32,951 |
| `geolocation` | Zip prefix → latitude, longitude | 1,000,163 |
| `product_category_name_translation` | Portuguese → English category names | 71 |

The grain is the thing to notice. `orders` is one row per order. `order_items` is one row per item, and an order can have several. That single fact determines every number in every dashboard afterwards: revenue summed at order grain and revenue summed at item grain are different numbers, and calling both of them "revenue" is how a warehouse loses trust.

`geolocation` is deliberately large and, in the end, deliberately unused: a million rows that no mart needed. For a while it was extracted into bronze every night anyway, which meant sixty megabytes of Parquet per run that nothing read. It is now excluded from the extract, and the honest version of that paragraph in the repository is: *this table exists in the source, I chose not to model it, and I removed it from the pipeline rather than pretend otherwise.*

The other thing the dataset forced is a decision about **time**. There is no reliable "updated_at" column, so a pipeline that reloads everything nightly is doing a hundred times more work than the change requires. I added an `_ingested_at` timestamp to the four fact tables and made the extract write them as daily deltas. That decision runs through the rest of this document: it changes the layout of bronze, the DDL of the raw tables, the deduplication in staging and the branching logic in Airflow.

---

## 3. Step 0 — The repository, before any data moved

I wanted the layout to say out loud what each part of the system does, because a repository is read far more often than it is written.

```
sales_data_lake/
├── docker-compose.yml           # postgres, minio, clickhouse, metabase
├── .env.example                 # every variable, no secrets
├── clickhouse-low-mem.xml       # server limits for a 2 GB container
├── data_csv/                    # raw Olist exports (git-ignored)
├── src/
│   ├── config.py                # pydantic-settings, fails fast
│   ├── clients/                 # boto3 client, bucket helper
│   ├── generator/               # synthetic rows for a chosen day
│   ├── pipelines/bronze/        # extract_to_bronze, cleanup_bronze
│   └── scripts/                 # load_data, dump/apply raw DDL, verification
├── dbt_lake/                    # every transformation, from raw onward
│   └── .ci/profiles.yml         # dummy profile so CI can parse without a DB
└── airflow-docker/              # Airflow 3, CeleryExecutor
```

Two rules made this layout work in practice.

First, infrastructure and application code live in separate mental boxes. `docker-compose.yml` at the root brings up four services; `airflow-docker/docker-compose.yaml` is a second, independent compose file for the orchestration stack. They talk to each other over one shared Docker network, `de-network`, and neither is nested inside the other. Both files declare that network as `external: true`, which means it has to exist before either stack starts — a detail that turns a clean machine's first `docker compose up` into an error message unless the README says `docker network create de-network` out loud. It now does.

Second, the code that runs inside a container is written as if it lives in a container. Module names are short and absolute (`from config import settings`, not relative paths up three levels), and `PYTHONPATH` points at `src/`. The same import works on the laptop and inside the Airflow worker, which saves an entire class of "but it ran on my machine" conversation.

There are now also two `.env.example` files — one per compose project — because the two stacks read different variables and a single file made it impossible to tell which one a given key belonged to. The parity check is one command per directory:

```bash
comm -23 <(grep -oE '^[A-Z_]+' .env | sort -u) \
         <(grep -oE '^[A-Z_]+' .env.example | sort -u)
```

Empty output means the example still documents everything the real file needs. It caught three variables that had quietly existed only on my machine.

![Repository tree](../photos/02-repo-tree.png)

*Caption: The monorepo layout. Note that `dbt_lake/` and `airflow-docker/` are siblings, not parent and child.*

Ports, because they will come up constantly later:

| Service | Inside Docker | From the host |
|---|---|---|
| Postgres (source) | 5432 | 5433 |
| MinIO | 9000 / 9001 (console) | 9000 / 9001 |
| ClickHouse | 8123 (HTTP) / 9000 (native) | 8123 / 9009 |
| Metabase | 3000 | 3000 |
| Airflow | 8080 | 8080 |

---

## 4. Step 1 — Getting the CSVs into Postgres

The first hop is deliberately dumb. `load_data.py` reads each CSV with pandas and writes it into `sales_db.public` with `if_exists="replace"`.

That is not a real ingestion strategy and I know it. A real one would track watermarks, handle deletes, and probably never reload everything from a file on disk. But the point of this stage is to have a *source of truth that behaves like an operational database* — with types, keys, and a query planner — so that the extraction step downstream is a real extraction and not just `cp *.csv`.

What I did take seriously is that types matter more than they look. pandas infers them, Postgres accepts them, and every one of those inferences becomes a contract for the four layers above. The zip-code prefix becomes an integer, which is fine until you hash it; the date columns arrive as text, which is why staging is full of `parseDateTimeBestEffortOrNull(toString(...))` rather than a simple cast.

Immediately after the load comes one command that is easy to forget and expensive to skip:

```bash
docker exec -i postgres_source psql -U postgres -d sales_db < src/generator/add_ingested_at.sql
```

It adds `_ingested_at` to the four fact tables. Skip it and every table looks like a dimension, the extract writes full snapshots, and the entire delta machinery silently never activates. That is a bug with no error message, which is the worst kind, so the README now has the command as a numbered step rather than a footnote.

![Connected to the source database](../photos/03-postgres-source.png)
*Caption: The nine tables after loading. Everything downstream depends on this schema being stable.*

---

## 5. Step 2 — Designing the bronze layer

Bronze is the layer I made a promise about: it is a byte-faithful copy of the source, and nothing above it is allowed to change it.

Concretely, `extract_to_bronze.py` does exactly one thing — reads a table from Postgres and writes it as Parquet into MinIO — and it never filters, renames, casts, or joins. If a number looks wrong in a dashboard three layers up, bronze is the place I go to find out whether the wrongness was in the data all along or something I introduced.

The first version of this script was the naive one:

```python
df = pd.read_sql_table(table_name=table, con=engine)
parquet_buffer = io.BytesIO()
df.to_parquet(parquet_buffer, index=False, engine="pyarrow")
parquet_buffer.seek(0)
s3_client.upload_fileobj(
    parquet_buffer, settings.BRONZE_BUCKET, f"bronze/{table}/{table}.parquet"
)
```

Read the whole table, serialize the whole table, upload. For eight tables under a hundred thousand rows this runs fine, which is exactly why it is a trap: the `BufferError` arrives the day a table grows, not the day you write the code. On this machine that day came early, because `geolocation` has a million rows and the container had a hard memory ceiling.

So I rewrote the extraction to stream. The table is read in chunks of 50,000 rows through a server-side cursor, each chunk is appended to a Parquet file on disk through `pyarrow.parquet.ParquetWriter` with 100,000-row groups, and only the finished file is uploaded:

```python
with engine.connect().execution_options(stream_results=True) as conn:
    chunks = pd.read_sql(text(f'SELECT * FROM "{table}"'), conn, chunksize=CHUNK_SIZE)

    first = next(chunks, None)
    if first is None:
        raise RuntimeError(f"table '{table}' is empty")

    schema = pa.Table.from_pandas(first, preserve_index=False).schema
    writer = pq.ParquetWriter(path, schema, compression="snappy")

    try:
        for i, chunk in enumerate(chain([first], chunks), start=1):
            arrow = pa.Table.from_pandas(chunk, preserve_index=False).cast(schema)
            writer.write_table(arrow, row_group_size=ROW_GROUP_SIZE)
    finally:
        writer.close()
```

Three details in that snippet are not decoration.

`stream_results=True` is what makes the cursor server-side. Without it SQLAlchemy quietly fetches the entire result set into memory anyway, and the chunking is theatre.

The schema is taken from the first chunk and every later chunk is `.cast()` to it. `from_pandas` infers types per batch, so a chunk where a nullable column happens to be entirely `NULL` gets inferred as the `null` type, and the write fails on a schema mismatch that looks like a pyarrow bug but is not.

The writer is created *before* the `try`, and closed exactly once in the `finally`. My earlier version initialized `writer = 0` and then checked `if writer is not None`. Zero is not `None`, so the check passed, and the `finally` block called `.close()` on an integer — which both raised the wrong exception and masked the real one underneath. That was a two-hour bug in a five-line block.

### The layout that changed everything

The second version of this script still wrote one file per table, `bronze/{table}/{table}.parquet`. That works until the pipeline has to run every night, and then the question becomes: what happens to yesterday's file?

Reloading it means rewriting the whole table every night for the sake of ten new orders. Not reloading it means the bucket slowly fills with files nobody can age out. So the layout became two layouts, chosen per table:

```
facts (have _ingested_at):   bronze/dt=2026-11-26/orders/orders.parquet
                             bronze/dt=2026-11-27/orders/orders.parquet   ← one per day

dims  (full snapshot):       bronze/customers/customers.parquet
```

The extract decides which one applies by asking Postgres, not by consulting a hardcoded list:

```python
def _incremental_tables(engine) -> set[str]:
    rows = conn.execute(text(
        "SELECT table_name FROM information_schema.columns "
        "WHERE table_schema = 'public' AND column_name = '_ingested_at'"
    )).all()
    return {row[0] for row in rows}
```

Adding the column in Postgres is enough to make a table incremental. The way to disable it is to drop the column, which is a change someone can see in a migration rather than a constant buried in Python.

There is one more detail that only exists because of the delta layout: an incremental table with **no rows for the chosen day** must not upload an empty file. An empty Parquet object is still an object, it still shows up in a bucket listing, and it still makes `raw.<table>` do work for nothing. The function returns `(None, 0)` in that case and writes nothing:

```python
if first is None or len(first) == 0:
    if incremental:
        print(f" no new rows for '{table}' on {dt} — skipping")
        os.unlink(tmp_path)
        return None, 0
    raise RuntimeError(f"Table '{table}' is empty — nothing to write")
```

Note the asymmetry, which is deliberate: a dimension that comes back empty means the load is broken, and that raises. A fact table with no new rows means the day was quiet, and that is fine.

![MinIO console showing the bronze bucket](../photos/04-minio-bronze.png)
*Caption: Daily partitions for the facts, one flat file per dimension.*

---

## 6. Step 3 — Teaching ClickHouse to read files it does not own

This is the step that changes what the project *is*. Before it, Parquet files in a bucket are just files. After it, they are queryable tables with a schema, and everything above can treat ClickHouse as a database rather than a file explorer.

Eight tables in the `raw` schema, each defined with the S3 engine. The fact tables read the whole partition tree:

```sql
CREATE TABLE raw.orders
(
    order_id String,
    customer_id String,
    order_status Nullable(String),
    order_purchase_timestamp Nullable(String),
    ...
    _ingested_at Nullable(DateTime64(6, 'UTC'))
)
ENGINE = S3(
    'http://minio-lakehouse:9000/bronze/bronze/dt=*/orders/orders.parquet',
    '__MINIO_ACCESS_KEY__',
    '__MINIO_SECRET_KEY__',
    'Parquet'
);
```

Four things in this DDL took a decision.

**The wildcard.** `dt=*/orders/orders.parquet` makes one table out of every daily partition. I avoided `**/orders.parquet`, which would also match a stale flat file if one ever appeared — the point of an explicit path is that it fails loudly when the layout changes instead of silently reading something else.

**`_ingested_at` is projected into the schema.** It lives in the parquet file whether or not the table declares it, but the models can only use it if it is declared. Declaring it is what makes correct deduplication possible; without it, staging has to order rows by *some* business column, and that is where the "highest price wins" bug came from (Section 10).

**Credentials are placeholders in the file.** The repository contains `__MINIO_ACCESS_KEY__`, and `apply-raw-ddl.sh` substitutes the real values from `.env` at apply time. A DDL dump is the single most likely place for a password to leak into git, because `SHOW CREATE TABLE` is exactly how you get one.

**The file is generated, not written.** `dump-raw-ddl.sh` pulls the live definitions out of ClickHouse and writes the file. So the checked-in DDL cannot drift from what the server actually runs — the only way to change it is to change the database and regenerate, which is also the only way to be sure the two agree.

The crucial property of `ENGINE = S3` is that it stores no data. The table is a pointer: every `SELECT` re-reads the Parquet files at that path. Two consequences I ended up relying on: refreshing bronze requires no `INSERT` and no `TRUNCATE` — replacing the files is enough; and `count()` is a real read, so it is a trustworthy check, while `system.tables.total_rows` is always zero for this engine and means nothing (I lost a while to that).

One thing that does *not* work, and cost an afternoon: hive-style partitioning. There is a tempting setting, `hive_partitioning = 1`, which sounds like it turns `dt=2026-11-26` in the path into a queryable column. It works for the `s3()` table function and does not work for `ENGINE = S3` — you get `Code: 47 Unknown expression identifier` and no explanation. That is why the date is a column in the *file* (`_ingested_at`) rather than something parsed out of the path.

---

## 7. Step 4 — The first version of silver and gold, in pandas

This is the part that no longer exists in the repository, and it is worth describing, because the reason it was replaced is the actual story.

Silver took the eight raw tables, cleaned and joined them in pandas, and wrote nine Parquet files back to MinIO, into a bucket named `lakehouse`. Gold read those, aggregated into three marts, and wrote three more Parquet files. Metabase did not talk to ClickHouse's own tables at all — it talked to three views created in the `default` database, and those views were nothing but `s3()` calls pointing at the gold Parquet files.

It worked. The dashboards rendered, the numbers were plausible, and the whole thing fit in a few files. Quality was enforced by a single script, `validate_order_data.py`, that you ran by hand after a run and that printed warnings to a terminal.

![The original Metabase dashboard, working](../photos/05-metabase-old-dashboard.jpg)
*Caption: The original dashboard over the pandas-built gold layer. Three cards, three views, no tests.*

So why throw it away? Three reasons, and they were not aesthetic.

**Memory.** Every transformation happened by materialising a DataFrame. Olist is small, so this looked free — but `geolocation` alone is a million rows, and the joins inside silver briefly held several copies of it. The container measured 765 MB at the peak against a server limit of about 763 MB. It survived by luck and by garbage collection arriving in time. On data ten times larger, the same code does not survive at all, and no amount of chunking fixes a `merge` between two large frames.

**No lineage, no tests that persist.** The pipeline had a fixed order of scripts and a `validate_order_data.py` that nobody ran on a schedule. If a column was missing from an intermediate Parquet, the failure surfaced two steps later as a `KeyError` in some mart, with nothing pointing at the cause. There was no way to ask "what reads this table?" other than grep.

**Duplication.** The three marts each rebuilt their own version of the base join: orders with items, with customers, with products, with sellers. The same `merge` chain written three times means three places to fix the same bug, and I had already fixed the same date-parsing bug in two of them.

The rewrite replaced all of that with a declarative layer where each model states what it wants and dbt works out the order, runs the tests, and draws the graph.

---

## 8. Step 5 — Why I threw the transformation layer away

The decision rule I settled on, and still think is right: **Python is for extraction and loading. Everything between bronze and the dashboard is SQL, and it is owned by dbt.**

That split is not arbitrary. Extraction is inherently imperative — connect, page through a cursor, handle a retry, upload a file. Transformation is inherently declarative — describe the result, let the engine figure out how.

The concrete cost of that decision was about a week: setting up the dbt project, writing twelve models, porting the tests, and then proving that the new layer produced the same numbers as the old one.

That last part is the part I would keep if I could keep only one thing. A rewrite is only finished when you can demonstrate it changed nothing — except where it was supposed to.

![dbt lineage graph](../photos/06-dbt-lineage.png)
*Caption: The lineage graph from `dbt docs`. Eight raw sources feed eight staging models, three intermediate models and five marts.*

---

## 9. Step 6 — Setting up the dbt project

`dbt_lake/` is a standard project, with four things worth calling out.

**One target.** The first version defined two, `pg_dev` and `ch_prod`, so a model could be checked against Postgres where the types are boring. In practice it was a trap: every command had to say `--target ch_prod` explicitly, and forgetting it built models into the wrong database with no error. The Postgres models never materialised into anything useful, so the target, the models and the Makefile targets that referenced them are all gone. One database, one target, no default to get wrong.

**Schema names are generated, not defaulted.** dbt's default behaviour appends the custom schema to the target's schema, so `silver` becomes `gold_silver`, which is not what anyone wants in an analytics database. One small macro fixes it globally:

```sql
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
```

**Packages are pinned, and one of them is a warning.** `dbt_utils` 1.4.1 for the generic tests and `unique_combination_of_columns`, `dbt_expectations` 0.10.4 for range assertions, `codegen` 0.14.1 for generating YAML from the warehouse, `audit_helper` 0.14.0 for comparing two relations during the migration. dbt 1.12 requires an explicit `version` on every entry and skips entries that lack one, which reads as "the package installed but nothing works". `calogica/dbt_expectations` is now deprecated in favour of `metaplane/dbt_expectations`; the pin still resolves, so it is a scheduled migration rather than a fire.

**Materialisations follow the layer, and they are not all `table`.** This is the decision I reversed during phase three, and the reversal is worth recording because the original reasoning was wrong in an instructive way.

The first version materialised staging and intermediate as tables, with the argument that *"a view over an S3-backed table would re-read the Parquet on every query, which defeats the purpose of staging at all."* That argument is wrong in one place: staging is read exactly once per build, by the models immediately above it. Making it a table pays for a copy on every run to save a scan that happens once.

The current configuration:

```yaml
staging:
  +materialized: view
intermediate:
  +materialized: view
marts:
  +materialized: table
  clickhouse:
    +engine: "MergeTree"
```

Gold stays `MergeTree` for the reason the original argument assumed everywhere: Metabase queries those tables on every dashboard refresh, and they change once per pipeline run. Silver is a view because nothing queries it except the next dbt model, in the same build.

The cost is a few seconds per build and no extra copies on disk. The switch back is one line, and it is written down in the README next to the setting rather than in a document nobody opens.

---

## 10. Step 7 — Staging: eight thin models over the raw tables

Staging models are boring on purpose. One model per raw table, named `stg_ch__<table>`, and each does exactly three things: select the columns explicitly, cast the types once, and rename to a consistent convention.

```sql
-- models/staging/clickhouse/stg_ch__orders.sql
with source as (select * from {{ source('ch_raw', 'orders') }}),

     cleaned as (select order_id,
                        customer_id,
                        lower(trimBoth(order_status)) as order_status,
                        parseDateTimeBestEffortOrNull(toString(order_purchase_timestamp)) as ordered_at,
                        parseDateTimeBestEffortOrNull(toString(order_delivered_customer_date)) as delivered_to_customer_at,
                        parseDateTimeBestEffortOrNull(toString(order_estimated_delivery_date)) as estimated_delivery_at,
                        _ingested_at
                 from source
                 where order_id is not null),

     deduped as (select *
                 from cleaned
                 order by _ingested_at desc nulls last
    limit 1 by order_id)

select * from deduped
```

No joins. No aggregations. No `CASE` expressions that someone will later need to change. The value of this layer is not in what it computes but in what it guarantees: everything above can assume column names and types, and when the source changes, exactly one file needs editing.

Four things about staging took real effort.

**Deduplication is the whole reason `_ingested_at` exists.** A fact can land in more than one `dt=` partition: a re-run of a past day, a backfill, a corrected row. Staging has to pick one row per key, and the obvious choice — the one the pandas version made, and the one I wrote first — is wrong:

```sql
-- no. picks the most expensive row, and prefers the old value
-- when a correction makes the price lower
order by item_price DESC limit 1 by (order_id, order_item_id)
```

A business column has no business deciding which version of a row is current. The rule is ingestion order, with missing history losing to any dated row:

```sql
order by _ingested_at desc nulls last limit 1 by (order_id, order_item_id)
```

The `nulls last` is not decoration either. ClickHouse sorts `NULL` first under `desc`, so without it the rows written before the column existed would *win* against every newer row — the exact bug the change was meant to fix, reintroduced by a sort modifier.

**A column named `i.order_id`.** At some point during the migration a model produced a column whose *name* contained a dot — an alias like `i.order_id` survived into the `CREATE TABLE` statement. ClickHouse creates that table without complaint. The failure only appears later, when a mart selects it as `i.order_id` and the parser reads it as `i` dotted into `order_id`, which does not exist. The check that catches it is a query, not a test:

```sql
SELECT table, name FROM system.columns
WHERE database = 'silver' AND name LIKE '%.%';
```

Zero rows, or the layer is poisoned.

**Sorting keys and nullable columns.** ClickHouse refuses to sort on a nullable column (`Code: 44`). The tempting fix is `coalesce(column, 'unknown')` in the model, which turns a missing date into a fake date and quietly breaks any reconciliation against the source. The correct fix is a table setting:

```sql
{{ config(settings={'allow_nullable_key': 1}) }}
```

**`order_by` on a view is a lie.** Every staging and intermediate model used to carry `{{ config(order_by='tuple()') }}`, a workaround for `Code: 47` when a model had no meaningful sort order. When the layers became views, the parameter stopped doing anything at all — views have no sort key. It does not fail the build, which is worse: it reads as if a physical layout exists, and the next person reasons about performance from a setting that is ignored. Eleven of those lines are gone. The marts keep theirs, because they are `MergeTree` and it is the actual primary key.

---

## 11. Step 8 — The intermediate layer and the grain of a sale

Three models, and the first of them carries the grain.

`int_sales_base` is the only place where the five core tables are joined, and it exists precisely so that the marts do not each build their own version of it:

```
order_items (one row per item)
  → join orders        on order_id        (order-level attributes: dates, status)
  → join customers     on customer_id     (state, city)
  → join products      on product_id      (category)
  → join sellers       on seller_id       (state, city)
  → left join product_category_name_translation on product_category_name
```

The grain is **one row per order item**. Not per order — per item. Everything else follows from that decision.

Two notes on that chain.

`order_payments` and `order_reviews` are *not* in it, and the earlier version of this section claimed they were. Both have multiple rows per order, so joining them at item grain multiplies rows and inflates revenue — the single most common way a marketplace dashboard reports numbers that are too high. Payment behaviour and review scores are aggregates of their own; they get their own paths to their own marts.

`product_category_name_translation` does not cover every product. It must be a `LEFT JOIN`, and the missing category is surfaced as `'other'` at the base rather than dropped, because dropping it removes revenue from the total and nobody notices until someone reconciles against the source.

Every column has an explicit alias. That is not stylistic fussiness — `city`, `state` and `zip_code_prefix` exist in four tables, and unaliased references are how `Code: 47` happens.

PII is hashed in **staging**, not here, through one macro (`hash_pii`) so the raw value never leaves the first layer. The earlier draft of this document said intermediate; the code has always been in `stg_ch__customers`, and the difference matters because it decides what a future model can accidentally expose.

The other two models are the delivery chain:

| Model | Grain | Exists because |
|---|---|---|
| `int_orders_delivery` | delivered order items, with actual and estimated delivery dates | delivery metrics need a date that is missing for cancelled orders |
| `int_orders_delivery_per_order` | one delivered order, collapsed from its items | review analysis is per order, not per item |

The second one was built from the first, and the first was originally a *copy* of the six-table join — thirty lines duplicated verbatim, which is a bug waiting for the day one copy changes. It now starts with `ref('int_sales_base')` and filters:

```sql
with sales as (select * from {{ ref('int_sales_base') }}),
     delivered as (select ..., delivered_to_customer_at as delivered_at, ...
                   from sales
                   where order_status = 'delivered'
                     and delivered_to_customer_at is not null)
select * from delivered
```

One join chain, one place to fix it.

![The int_sales_base model in the editor](../photos/07-intermediate-model.png)
*Caption: One join chain, aliased once, reused by every mart.*

---

## 12. Step 9 — Five marts, five grains

Each mart answers one question for one audience, and states its grain in its own YAML so the answer cannot drift.

| Mart | Rows   | Grain |
|---|--------|---|
| `mart_sales_by_category` | ~74    | one product category |
| `mart_geo_analytics` | ~4,300 | one (state, city) pair |
| `mart_seller_performance` | ~3,095 | one seller |
| `mart_delivery_performance` | ~110,000 | one delivered order item |
| `mart_review_scores` | ≤ 5    | one delay bucket (`0`, `1-3`, `4-7`, `8+`, `unknown`) |

The first three existed in the pandas version. The last two exist because the rewrite made them cheap: once the join chain is a model with a documented grain, "delivery performance per item" is a `dateDiff` and a filter, not a new pipeline.

Two of them are worth a note on their numbers.

`mart_delivery_performance` floors `late_days` at zero, so an early delivery is `0`, not `-3`. The un-floored difference is still available as `is_late`, and `estimated_days` is kept separately, because "how early" and "how late" are different business questions and averaging them together produces a number nobody can act on.

`mart_review_scores` has a bucket called `unknown`, and it is not leftover: an order with no estimated delivery date has `NULL` late days, and a `CASE` expression would quietly push it into whatever branch came last. It is written as an explicit `multiIf(late_days is null, 'unknown', ...)` and the bucket is in `accepted_values`, so a data gap becomes a visible row in a dashboard instead of a silent subtraction from the total.

All five are materialised as `MergeTree` tables in ClickHouse, which is the first point in the project where ClickHouse actually stores data of its own.

![Five marts in ClickHouse](../photos/08-marts-in-clickhouse.png)
*Caption: The gold layer as real tables. Row counts match the source exactly.*

---

## 13. Step 10 — Replacing a validation script with 56 tests

The pandas version had `validate_order_data.py`: a script you ran manually, which printed warnings, which nobody acted on. The dbt version has 56 data tests that run as part of the build and fail the run.

Three families, all generic and all declared next to the models:

**`unique` and `not_null` on every primary key.** `order_id` in `stg_ch__orders`, `product_id` in products, the composite key of every mart. This is the cheapest possible test and it catches the most expensive class of bug — a join that multiplied rows.

**`accepted_values` on categorical columns.** `order_status` may only be one of the eight known statuses; `customer_state` is one of 27; `is_late` is `0` or `1`. This is how a new status appearing in the source becomes a failing test instead of a wrong number on a dashboard.

**`relationships` and range checks across layers.** Every `customer_id` in the sales base must exist in `stg_ch__customers`; `item_price`, `freight_amount`, `late_days` and `purchase_days` are never negative; `share_low_scores` is between 0 and 1.

```yaml
models:
  - name: mart_seller_performance
    description: "One row per seller. Grain enforced by the unique test on seller_id."
    columns:
      - name: seller_id
        data_tests: [ not_null, unique ]
      - name: total_gross_revenue
        data_tests:
          - dbt_utils.accepted_range:
              arguments:
                min_value: 0
```

The earlier version of this section promised singular tests in `tests/` — "freight is never negative, delivered dates are never earlier than purchase dates". They were never written; `tests/` contains a `.gitkeep` and nothing else. Every rule above is a generic test, which is the honest description and also the reason the count is 56 rather than 60-odd.

The build output is the acceptance report:

```
Finished running 1 seed, 5 table models, 56 data tests, 11 view models
Done. PASS=73 WARN=0 ERROR=0 SKIP=0 TOTAL=73
```

`ERROR=0` is the number that matters. In the pandas version, "did it work?" meant "did the script exit without an exception?", which is a much weaker question.

---

## 14. Step 11 — Seeds: the two categories that lived in Python

One of the four bugs found during the rewrite was this: two product categories had their English translation hardcoded in a Python dictionary inside the pandas silver step. It worked. But a mapping that lives inside a function is invisible to everyone who is not reading that function, and it cannot be reviewed, tested, or updated by anyone outside the code.

It became `seeds/category_translations_extra.csv`:

```csv
product_category_name,product_category_name_english
portateis_cozinha_e_preparadores_de_alimentos,kitchen_portables_and_food_preparers
pc_gamer,pc_gamer
```

Two rows. It took less time to move than to explain. That is usually the case with things that belong in a warehouse rather than in a script.

---

## 15. Step 12 — Orchestration: doing nothing is a feature

One DAG, `medallion_pipeline`. The first version was four tasks in a straight line:

```
extract_to_bronze → dbt_silver → dbt_gold → dbt_docs
```

It works, and it is wrong for a nightly job. Every night it re-extracted eight tables and rebuilt the entire warehouse, whether or not anything had changed — and on a real schedule, most nights nothing has.

The current graph:

```
get_tables
  → bronze.expand(table=…)      ×8, pool bronze_extract (3 slots)
    → check_data                branch on md5 of every parquet
        ├─ something changed → dbt.build_silver → dbt.build_gold → dbt.docs
        └─ nothing changed   → notify_unchanged
    → finish                    writes the state, prints the summary
```

Four decisions in that graph are worth defending.

**The branch is on content, not on row counts.** Counting rows per table was the obvious approach and it does not work: dimensions are loaded as a *full snapshot*, so their row count is identical every night even when the content changed — a renamed category or a corrected city would be invisible. The extract now returns the md5 of each parquet file it wrote, and `check_data` compares all eight against a snapshot from the last successful run, stored in an Airflow `Variable`:

```python
changed = [item["table"] for item in results
           if item.get("md5") and previous.get(item["table"]) != item["md5"]]
return "dbt.build_silver" if changed else "notify_unchanged"
```

The md5 is computed on the local file before upload, so it costs a file read and not an S3 round trip.

**The state is written at the end, not at the branch.** `finish` runs after dbt and depends on it, so if the build fails the snapshot is not updated and the next run retries instead of silently skipping. Writing it in `check_data` would have produced the worst possible failure mode: one bad night, and every following night decides there is nothing to do.

**Eight parallel extracts under one pool.** `bronze_extract` has three slots, so three tables load at a time; `clickhouse` has one, because two dbt runs writing to the same database is not parallelism, it is corruption. The DAG also uses dynamic task mapping (`bronze.expand`), which means adding a table is one line in `ALL_TABLES`, not a new task.

**A quiet run is a successful run.** `notify_unchanged` prints one line and turns green. A pipeline that fails when it has nothing to do trains people to ignore failures.

![The DAG graph in Airflow](../photos/09-airflow-dag.png)
*Caption: Eight mapped extracts, a branch, and a task that only succeeds when there is nothing to do.*

The dbt tasks shell out with explicit selectors and an explicit target:

```python
@task.bash(task_id="build_silver")
def dbt_silver() -> str:
    return f"cd {DBT_DIR} && {DBT} build --target ch_prod --select tag:silver {COMMON}"
```

Note the missing `+`: silver is built in its own task, so gold can select `tag:gold` alone and its ancestors are already there. The `+` is still the right answer for one-shot local builds (`--select +tag:gold`), and the difference between the two is exactly the difference between a DAG that runs layers in order and a single command that has to do everything at once.

Two evenings went into making the DAG run at all, and both causes were worth writing down.

**The `dbt_` prefix trap.** dbt 1.12 scans `sys.path` at import time and treats *any* module whose name starts with `dbt_` as a dbt plugin, importing it to look for a `plugins` attribute. My DAG file was named `dbt_lake_dag.py` and sat in `/opt/airflow/dags`, which is on `sys.path`. So the moment dbt started, it imported my DAG, which executed Airflow's `settings.initialize()` outside an Airflow process, which failed with `Could not parse SQLAlchemy URL` — an error with no obvious connection to what had actually happened. The rule now feels obvious: **no file inside `dags/` starts with `dbt_`.**

**Three files, one `dag_id`.** During the migration I had accumulated three DAG files that all declared `dag_id="medallion_pipeline"`. Airflow did not complain loudly — it simply picked one, and I was editing a different one than the scheduler was reading.

The container is a custom image on top of `apache/airflow:3.3.2`, with dependencies installed by `uv` as `--system`. `requirements.txt` is generated by `uv export` and never edited by hand; the dbt pins live separately in `requirements-dbt.txt` so that regenerating the Airflow requirements cannot silently change the warehouse tooling.

---

## 16. Step 13 — Proving the rewrite changed nothing (and fixed four things)

A rewrite is not done when the tests pass. It is done when you can prove the numbers did not move.

I compared the old and new layers at the row level, not the aggregate level — same number of rows per mart, same set of keys, same values joined by key:

| Mart | Rows (old) | Rows (new) | Match |
|---|---|---|---|
| `mart_sales_by_category` | 74 | 74 | exact |
| `mart_geo_analytics` | 4,300 | 4,300 | exact |
| `mart_seller_performance` | 3,095 | 3,095 | exact |

Then the sums, which is where small differences would show up:

| Measure | Pandas | dbt | Delta |
|---|---|---|---|
| Category revenue | 13,591,643.70 | 13,591,574.86 | 68.84 (0.0005%) |
| Seller gross revenue | 15,843,553.24 | 15,843,425.84 | 127.40 (0.0008%) |

A delta of five parts per million is not zero, and I did not wave it away. It traces to two order items whose `order_id` appears in `order_items` but not in `orders` — in the old pipeline those rows were silently dropped by an inner join, in the new one they are handled explicitly. A difference that small, explained, is a sign the reconciliation was done properly. A difference of zero would have meant I was not looking carefully enough.

The two newer marts have nothing to reconcile against: they did not exist in the pandas version, which is the point. 
`mart_delivery_performance` is instead checked by its tests — 110,239 rows, `(order_id, order_item_id)` unique, `late_days ≥ 0`, `customer_state` in the 27 known values.

**And the rewrite found four real bugs**, none of which were visible while the pandas version was "working":

| What it was | Why it was invisible | What it is now |
|---|---|---|
| A column called `avg_order_value` that actually stored the *minimum* order timestamp | nobody read the column definition, only the name | two columns: `first_order_at`, `last_order_at` |
| `avg_freiht_cost` — a typo in a column name | dashboards referenced the typo, so everything looked consistent | `avg_freight_cost` |
| `customer_zip_code_prefix` was overwritten with its own hash | the column still existed with a plausible type | original kept in bronze, hash added as `zip_code_hash` |
| two category translations hardcoded in Python | the categories rendered correctly | moved into `seeds/` |

The `avg_order_value` one is my favourite, because the name was not just slightly wrong, it described a completely different metric. Every consumer of that column believed they were looking at an average sale value and were actually looking at a date.

---

## 17. Step 14 — CI that actually runs

The repository has a GitHub Action on every push:

```yaml
- run: uv sync --frozen
- run: uv run ruff check src airflow-docker/dags
- run: uv run dbt deps  --project-dir dbt_lake --profiles-dir dbt_lake/.ci
- run: uv run dbt parse --project-dir dbt_lake --profiles-dir dbt_lake/.ci
```

`dbt parse` validates every model, macro and `ref()` without a warehouse, which is the cheapest possible smoke test: it catches a typo in a model name, a Jinja error, a missing macro, and a broken `schema.yml` in about ten seconds. It does *not* catch SQL that ClickHouse rejects at execution — the delivery model in this project had a reference to a non-existent CTE for weeks, and parse was perfectly happy with it.

Two things made CI green rather than decorative.

**A dummy profile.** `dbt parse` does not connect to anything, but it still resolves the profile name from `dbt_project.yml`. A committed `dbt_lake/.ci/profiles.yml` with placeholder credentials satisfies that without putting a secret in the repository.

**A rule set that matches the local one.** Ruff had no configuration in `pyproject.toml`, so it fell back to `E4/E7/E9/F` — meaning my local run (with a wider selection inherited from somewhere) and CI disagreed, and "it passes locally" meant nothing. The selection is now explicit in `pyproject.toml`, and the two runs are the same run.

The first version of this workflow had `on: push: branches: [main]` while the default branch is `master`, so it never ran on a push at all. Nothing failed; nothing happened. That is the quietest possible CI bug, and it survived a week because a missing badge does not look like an error.

---

## 18. Step 15 — Metabase, and the database that cannot be dropped

Metabase connects to ClickHouse over JDBC, HTTP port 8123, and reads only `gold`. Nobody should be able to query `raw` or `silver` from a dashboard — those layers are allowed to change shape, and a dashboard holding them in place is a dashboard that prevents refactoring.

Getting there involved debugging that had nothing to do with SQL, and it is worth recording because it repeats in every BI tool.

**Cards failed with a generic display error.** The cards were built when the connection exposed a `default` database containing three compatibility views (`default.mart_*` pointing at the old gold Parquet). When I changed the database list on the connection, Metabase re-introspected the schema, the cards lost their field references, and every one of them failed with "There was a problem displaying this chart" — which looks like a query error and is actually a metadata error.

**The `default` database cannot be removed.** It is ClickHouse's system database. "Not having `default`" has to be achieved the other way around: keep no views in it, and point the connection at `gold`.

**One setting truncating every result.** `max_result_rows` set to 100 will happily cut a 4,300-row mart down to 100 rows, and the dashboard renders a plausible-looking chart with a tenth of the data.

The final state: five marts, cards rebuilt against `gold`, no settings overrides on the connection.

![Metabase connected to the gold database](../photos/10-metabase-connection.png)
*Caption: The connection after the fix — `gold` only, no settings overrides, JDBC compression off.*

---

## 19. What I would do differently

The honest list, in the order I would fix it.

**`dt` follows UTC, and I never wrote that down.** `ds` comes from the Airflow logical date; `_ingested_at::date` is evaluated in the Postgres session timezone. The pipeline is internally consistent, but a run scheduled at 00:30 Moscow time is labelled with the previous UTC date, and the partition names do not match the local calendar a human would expect. Fixing it means choosing one calendar and re-partitioning, which is a migration, not an edit. Until then it is in `Known limitations` in the README instead of being discovered by someone else.

**The bucket and the prefix are both called `bronze`.** So the S3 path is `bronze/bronze/dt=…/orders/orders.parquet`, and every DDL line carries the stutter. Harmless, and the kind of thing that is trivial at the start and annoying forever.

**No singular tests.** Every test in the project is generic. The business rules I actually care about — delivered never before purchased, revenue in a category mart equal to the sum of its items — are still unwritten, because defining them properly needs a `tests/` file with a query rather than a YAML block, and I kept choosing the cheaper test. The 56 that exist are real and useful; they are not the ones a domain expert would ask for.

**No source freshness.** `dbt source freshness` needs queryable timestamps, and `raw.*` is stateless by design. The pipeline's answer to "is the data fresh?" is currently "look at the last DAG run", which is weaker than it sounds when the run is green but the extract wrote nothing.

**One node, one laptop.** ClickHouse is not a cluster here, the memory limits are sized for 8 GB of RAM, and nothing in the project would survive a second concurrent dbt run. That is fine for a portfolio and is not a design that pretends otherwise.

---

## 20. Every error I hit, in one table

| Symptom | Actual cause | Fix |
|---|---|---|
| `Code: 47 UNKNOWN_IDENTIFIER` | `order_by` references a column outside the engine clause's scope; a CTE wrapper does not help because ClickHouse inlines CTEs | `order_by` on the model, or none at all if it is a view |
| `Code: 44 Sorting key contains nullable columns` | sorting key declared on a nullable column | `settings={'allow_nullable_key': 1}` |
| Mart breaks with a column called `i.order_id` | a dotted alias survived into `CREATE TABLE`; ClickHouse accepts it, then parses it as a qualified reference | `system.columns WHERE name LIKE '%.%'`, then drop and rebuild |
| `--select tag:gold` builds marts but not their inputs | tags select exactly what they match | `--select +tag:gold` |
| `raw.*` reports zero rows in `system.tables` | `ENGINE = S3` stores nothing, so `total_rows` is meaningless | `count()` against the table |
| `Code: 47` for `dt` after adding `hive_partitioning = 1` | hive partitioning only works for the `s3()` table function, not for `ENGINE = S3` | keep the date as a column (`_ingested_at`) |
| `Code: 499 InvalidAccessKeyId` in a `DESCRIBE s3(...)` | shell substitution put the wrong string into the credentials argument | load `.env` with `set -a; source .env; set +a` and use `$MINIO_ACCESS_KEY` |
| `Alter of type 'ADD_COLUMN' is not supported by storage S3` | S3 tables hold no data, so their schema cannot be altered in place | edit the DDL file, `apply-raw-ddl.sh --force`, regenerate with `dump-raw-ddl.sh` |
| `Code: 184 ILLEGAL_AGGREGATION: max(estimated_delivery_at) AS estimated_delivery_at inside another aggregate` | ClickHouse substitutes a column alias into expressions of the same `SELECT`, so `estimated_delivery_at` inside `greatest(dateDiff(...))` resolved to the alias `max(...)` | compute the per-row value in a CTE, aggregate in the next one |
| `Could not parse SQLAlchemy URL` when running dbt | dbt 1.12 imports every `dbt_*` module on `sys.path`; my DAG file was named `dbt_lake_dag.py` | rename the file; never start a DAG file with `dbt_` |
| Two DAGs, one `dag_id` | three files declared the same id | one file per `dag_id` |
| `AttributeError: 'int' object has no attribute 'close'` | `writer = 0` initialisation, and `0 is not None` is true | create the writer inside the `try`, close once in `finally` |
| Schema mismatch on the second chunk | `pa.Table.from_pandas` infers `null` type for an all-null batch | `.cast(schema)` to the first chunk's schema |
| `ValueError: Invalid endpoint: http://minio_lakehouse:9000` | underscores are illegal in hostnames; botocore rejects the URL before any network call | `minio-lakehouse` (the container name), and `localhost` from the host |
| `ModuleNotFoundError: No module named 'config'` | `src/` is the import root and was not on `PYTHONPATH` | `PYTHONPATH=src` on the host; already set inside the Airflow container |
| `ImportError: cannot import name 's3_client' from partially initialized module 'clients'` | `bucket_functions` imported from the package that was still initialising, so the order of imports in `clients/__init__.py` decided whether the app started | import the module, not the package: `from .create_s3_client import s3_client` |
| `TypeError: 'NoneType' object is not subscriptable` in the DAG | the container still had the previous version of `extract_to_bronze`, which returned `None` instead of a list | keep `dags/` and `src/` in one commit; the return type is now annotated `-> list[dict]` |
| `ValidationError: BRONZE_BUCKET Field required` | the old config silently defaulted the bucket, so a missing variable surfaced three layers down | strict `pydantic-settings`, `.env.example` per compose project |
| Workflow never runs | `on: push: branches: [main]` while the branch is `master` | match the default branch, or drop the filter |
| `network de-network not found` | both compose files declare the network as `external: true` | `docker network create de-network` before the first `up` |
| `Could not find profile named 'dbt_lake'` in a fresh clone | `profiles.yml` is git-ignored, and nothing tells the reader to create it | committed `profiles.example.yml` plus a numbered step in the README |
| Metabase cards: "problem displaying this chart" | the connection's database list changed, Metabase re-introspected, cards lost field ids | rebuild the cards against the new schema |
| Dashboard shows 100 rows instead of 4,300 | `max_result_rows=100` in the connection settings | leave the settings field empty |

---

## 21. Appendix — commands worth remembering

```bash
# Run a single model and everything downstream of it
dbt build --target ch_prod --select int_sales_base+ --profiles-dir .

# Check for dotted column names that will break later
docker exec clickhouse-lakehouse clickhouse-client --password clickhouse --query \
  "SELECT table, name FROM system.columns WHERE database='silver' AND name LIKE '%.%'"

# Which storage path is each raw table actually reading?
docker exec clickhouse-lakehouse clickhouse-client --password clickhouse --query \
  "SELECT name, engine FROM system.tables WHERE database='raw'"

# How many partitions does a fact table really span?
docker exec clickhouse-lakehouse clickhouse-client --password clickhouse --query \
  "SELECT uniqExact(_path) FROM raw.orders"

# Row counts, source versus bronze
docker exec clickhouse-lakehouse clickhouse-client --password clickhouse --query \
  "SELECT 'orders' t, count() FROM raw.orders
   UNION ALL SELECT 'customers', count() FROM raw.customers FORMAT PrettyCompact"

# Run the extraction the way production runs it
docker compose -f airflow-docker/docker-compose.yaml exec -w /opt/airflow/src \
  airflow-worker python -m pipelines.bronze.extract_to_bronze

# Generate a day of data and watch the incremental branch
cd src && uv run python -m generator.generate --ds 2026-11-30 --rows 10

# Prove the docs artifact is fresh
dbt docs generate --target ch_prod --profiles-dir .
```
---

*Dataset: [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce), Kaggle.*
