# windmills_htap

An HTAP workload for the DuckDB secondary engine (DUCKDB_SE) for Percona
Server: wind farms produce electricity, customers consume it, producers are
paid. Writers keep inserting on InnoDB, live readers read InnoDB, reporters
run requests and reports in DuckDB over the live data (LIVE scope) and over
up to 20 years of history that InnoDB no longer holds (FULL scope).

The design and its reasons: `DESIGN.md` in this directory.

Written by Marco Tusa and Clio Annali, an Anthropic Claude model.

## Files

| File | What |
|---|---|
| `windmills_htap.lua` | the script sysbench runs |
| `htap_common.lua` | options, schema, prepare, archive, duckdb_load / duckdb_unload, cleanup |
| `htap_data.lua` | the data generator (deterministic: a function of `--seed`, the id, the day and the hour) |
| `htap_reports.lua` | the requests and reports, their SQL |
| `htap_run.lua` | the run (writers, live readers, reporters), duckdb_check, report_list, report_once |

Run from `src/lua` (the windmills scripts' convention):

```bash
cd sysbench/src/lua
sysbench windmills_htap/windmills_htap.lua help
```

## The server

The DuckDB plugin loaded, with the binary log settings it needs (see the
plugin's HOWTO): `log_bin`, `binlog_format=ROW`, `binlog_row_image=FULL`,
`binlog_row_metadata=FULL`, `gtid_mode=ON`, `binlog_order_commits=ON`,
`sync_binlog=1`. The user needs, on the schema: CREATE, DROP, INDEX, ALTER
(SECONDARY_LOAD / UNLOAD), INSERT, UPDATE, DELETE, SELECT; globally
`TRANSACTION_GTID_TAG` (the tagged purges) and `DUCKDB_HISTORY_READER`
(FULL scope), and PROCESS for `duckdb_unload` to see which tables have a
copy (`information_schema.DUCKDB_TABLES`).

With `--duckdb=off` the tables have no secondary engine and the purges no
tag: the same workload on a server without the plugin, the InnoDB baseline.

## Steps

```bash
OPTS="--mysql-host=... --mysql-user=... --mysql-password=... --mysql-db=htap"

# 1. Tables and 20 years of data in InnoDB (parallel: one unit per thread,
#    a year of production or of consumption)
sysbench windmills_htap/windmills_htap.lua $OPTS --threads=8 prepare
# 2. The DuckDB copies
sysbench windmills_htap/windmills_htap.lua $OPTS --threads=4 duckdb_load
# 3. Purge from InnoDB everything older than the live window, with the tag:
#    DuckDB keeps it archived (one set per thread)
sysbench windmills_htap/windmills_htap.lua $OPTS --threads=1 archive
# 4. Run: threads = writers + live readers + reporters
sysbench windmills_htap/windmills_htap.lua $OPTS run --threads=16 \
  --writer_threads=4 --live_threads=8 --report_threads=4 --report_scope=MIXED --time=600
# 5. With the writers stopped: InnoDB against DuckDB, and the archived rows
sysbench windmills_htap/windmills_htap.lua $OPTS duckdb_check
```

`cleanup` drops the tables (DuckDB copies with them, archived rows
included). `duckdb_unload` unloads the copies and keeps the InnoDB tables;
the history copies only with `--duckdb_unload_history=on`.

### Sizes and time

The defaults (1,000 windmills, 20,000 customers, 500 locations, 20 years)
make about 175 M production rows, 146 M daily consumption rows and 350 M
zone rows. To be measured: start with `--years=1` and `--years=2` and
extrapolate; `--zone_grain=region` makes the zone table 25 times smaller.
A small set to try things: `--regions=6 --locations=12 --producers=8
--windmills=20 --customers=200 --years=2` (about 1 M rows, a minute).

Every command must get the same size options (`--windmills`,
`--customers`, `--years`, `--first_year`, `--seed`, ...): the scripts
compute ids, the live window and the data from them.

## Threads

| Class | Option | What it does |
|---|---|---|
| Writers | `--writer_threads` (the first N) | a simulated clock from the end of the data, an hour every `--sim_hour_ms` (0: as fast as possible); per hour the production of its windmills and the zone consumption, per day the daily consumption of its customers; now and then a customer stops, changes supplier or starts, a windmill is retired, a tariff changes (1 January, sometimes 1 July); on the first of a month the purge of the days leaving the live window (`--purge=on`, tagged) |
| Live readers | `--live_threads` | point and short range reads on InnoDB (`use_secondary_engine=OFF`): L1 a windmill's last 24 hours, L2 a customer's month and bill, L3 a customer's open contracts, L4 a location's windmills not producing, L5 a producer's production today |
| Reporters | `--report_threads` (the last N) | one request or report per event, `use_secondary_engine = --report_mode` (ON, FORCED, OFF: the InnoDB baseline) |

Writers split the locations of a set among them (with their customers and
windmills); with `--tables=N` the writers are spread over the sets.

## Requests and reports

`report_list` prints them all. Requests (`*q`) ask about one subject over a
date range; reports cover the whole population. Groups: `c` customers, `p`
producers, `a` areas, `m` market.

| Name | Question |
|---|---|
| cq1 | customer X: kWh and amount paid per month in [from, to) |
| cq2 | customer X: the bill of one month, by producer and band, with subtotals |
| cq3 | customer X: each year against the year before and against its peers |
| c1 | top 10 customers per region and year |
| c2 | quartiles of daily kWh per kind and year |
| c3 | average price paid per kWh by kind, region and year |
| pq1 | producer X: kWh and feed-in revenue per windmill in [from, to) |
| pq2 | producer X: missed production by cause, and the revenue lost |
| p1 | feed-in revenue per producer and year |
| p2 | availability per model and age |
| p3 | windmills that produced over 20% less than the year before |
| p4 | market share per producer, region and year, and its change |
| p5 | lifetime totals per producer (FULL scope) |
| aq1 | region X: consumption and production per day in [from, to) |
| a1 | load profile per climate, kind, season and hour |
| a2 | the 10 peak hours per region and year |
| a3 | hours where production did not cover consumption, per region and month |
| a4 | consumption per region, location and kind, with subtotals |
| a5 | 30-day moving average of production per location: monthly low and high |
| a6 | production per wind speed band and season, storm stops |
| a7 | consumption of locations named 'Mál...' (accents and case ignored) |
| a8 | heating and cooling: summer and winter against spring and autumn |
| m1 | customers who changed supplier, with their suppliers' names |
| m2 | customers started and stopped per year and region, with subtotals |
| m3 | region X: every price change of its tariff |

Choosing what runs:

- `--reports=all` (default), a name (`--reports=cq1`), a list
  (`--reports=cq1,p1,a1`), groups (`--reports=c,p`), a kind
  (`--reports=requests` or `reports`); mixed freely;
- `--report_weights=cq1:5,a1:2`: how often each runs (default 1);
- `--report_scope=LIVE|FULL|MIXED`: requests pick a range in the live
  window (LIVE) or in the whole history (FULL); reports run in that scope;
  MIXED chooses per event. FULL needs DuckDB (`--report_mode` ON or
  FORCED); with OFF everything runs on InnoDB over the live window.

Each thread prints, at the end, per request or report and scope: runs, how
many ran in DuckDB, errors, average and p95 time, and why one stayed on
InnoDB. Under ON a query may stay on InnoDB below MySQL's cost threshold
(`secondary_engine_cost_threshold`); FORCED sends every query to DuckDB, or
fails if the plugin refuses it.

### One specific question

```bash
sysbench windmills_htap/windmills_htap.lua $OPTS report_once --reports=cq1 \
  --customer=4711 --from=2009-03-01 --to=2011-07-01 --print_sql
```

runs it once on set 1 and prints where it ran (InnoDB or DuckDB), the time
and the first `--print_rows` rows. A range older than the live window runs
in FULL scope. Without the fixed options the subject and the range are
random; `--reports=all` runs each once.

## What to compare

- the same run with `--report_mode=OFF` (reports on InnoDB, live window
  only) and with ON / FORCED;
- live readers alone, then with reporters: their p95 should not move;
- writers: their write time per hour, and the applier lag the reporters met
  (`duckdb_apply_lag_seconds`, in the reporters' summary line);
- the InnoDB size with one live year against 20 years (prepare without
  archive), and the DuckDB repository size.

## duckdb_check

With the writers stopped, it waits for the binlog applier, runs every
report (or `--duckdb_check_reports`) in LIVE scope on InnoDB and with
FORCED in DuckDB and compares the results line by line (requests with
subject 1 over the live window), then compares row counts: InnoDB against
DuckDB's live rows, and DuckDB's archived rows against the rows the tagged
purges deleted (`htap_purge_log`).

A refused report is listed as REFUSED with the plugin's reason: InnoDB
answers it under ON (never a wrong result); under FULL scope it fails.

## Options

`help` lists them with their defaults. Besides the above: `--tables` (sets
of tables, suffix 1..N), `--first_year` (2006), `--years` (20),
`--live_years` (1), `--seed`, `--auto_inc` (the writers add customers and
windmills only with it), `--skip_trx`, `--create_secondary`,
`--create_indexes_before_dataload`, `--mysql_storage_engine`,
`--mysql_table_options`, `--report_loaded_rows_every`, `--reconnect`,
`--stats_format` (human, csv, json), `--history_undo_days`,
`--report_wait_applied` (reports wait for the applier).

sysbench's driver prints a FATAL line with the statement of a failed query
(a refusal under FORCED or in FULL scope); the run goes on and the
summaries count them.
