# windmills_htap: an HTAP workload for the DuckDB secondary engine

Design for review (Marco), 2026-12-08. Written by Clio Annali, an
Anthropic Claude model, with Marco Tusa.

## Goal

Show, on one server, what the DuckDB secondary engine (DUCKDB_SE) is for:

1. **writes** keep going on InnoDB, and InnoDB stays small (one live year);
2. **live reads** (point and short range) stay on InnoDB, their latency
   unchanged;
3. **reports** run in DuckDB, over the recent data (LIVE scope) and over
   20 years of history that InnoDB no longer holds (FULL scope).

Each of the three is measured on its own, under the same run. The domain:
wind farms that produce electricity, customers that consume it, producers
paid for it.

## Schema

### Conventions (from `windmills/oltp_common.lua`)

- A table's own columns do not repeat its name: `windmill.id`, not
  `windmill.windmill_id`. A column that refers to another table carries
  that table's name: `production.windmill_id`, `contract.customer_id`,
  `contract.producer_id`.
- Every table has `id` as its primary key, AUTO_INCREMENT under
  `--auto_inc` (the default), client-generated otherwise, as the
  windmills scripts. The facts have a unique key on their grain besides
  (`windmill_id, hour`), so the primary key is time-ordered overall (good
  for DuckDB's zone maps, DWL-24) and the live reads use the unique key.
- Table names: `region`, `location`, `producer`, `windmill`, `customer`,
  `tariff`, `contract`, `production`, `consumption_day`,
  `consumption_zone`, with the set number as suffix (`windmill1`,
  `production1`, ...) for `--tables` sets, as the windmills scripts
  number theirs.
- The windmills options keep their meaning: `--tables`, `--auto_inc`,
  `--skip_trx`, `--create_secondary`, `--create_compound`,
  `--create_indexes_before_dataload`, `--mysql_storage_engine`,
  `--mysql_table_options`, `--number_of_continents` (the same continent
  list), `--report_loaded_rows_every`, `--reconnect`, `--stats_format`.
- Index names in the windmills style (`kuuid_x`, `IDX_millid`, ...).

### Dimensions

| Table | Rows (default) | Columns |
|---|---|---|
| `region` | 20 | id, name, continent, timezone, climate ENUM('hot','temperate','cold') |
| `location` | 500 | id, region_id, name (`utf8mb4_0900_ai_ci`: accents, cases), latitude, longitude, wind_class, continent |
| `producer` | 200 | id, uuid, name, country, kind ENUM('cooperative','utility','private','municipal'), since, active |
| `windmill` | 1,000 | **the windmills fields**: id, uuid, millid, kwatts_s, date, location, continent, active, time (TIMESTAMP ON UPDATE), strrecordtype; **and more**: producer_id, location_id, model, capacity_kw, hub_height_m, rotor_m, latitude, longitude, installed, retired NULL, last_maintenance NULL, status ENUM('ok','reduced','stopped','maintenance') |
| `customer` | 20,000 | id, uuid, name (`_ci`), kind ENUM('residential','business','industry','public'), location_id, since, until NULL, active |
| `tariff` | about 6,000 over 20 years | id, region_id, kind (the consumer kind), season ENUM('winter','spring','summer','autumn'), band ENUM('night','standard','peak'), price_kwh DECIMAL(8,5), valid_from, valid_to |
| `contract` | about 30,000 over 20 years | id, customer_id, producer_id, share DECIMAL(5,4), premium_kwh DECIMAL(8,5), valid_from, valid_to |

`tariff` and `contract` keep history too (`retain_history`): a price or a
supply share is never updated in place; a change closes the version in
force (`valid_to`) and inserts a new one. Versions that ended before the
live window are purged with the tag like the facts: InnoDB keeps the
versions in force and recent ones, DuckDB every version of the 20 years,
which the long-term cost and revenue reports need.

Hour bands (proposal): fixed hours, the same everywhere (local time of
the region): `night` 00-07, `peak` 17-21, `standard` the rest. Hourly
facts find their band with a CASE on HOUR(); the daily consumption
stores its kWh per band, so a bill is exact without hourly rows per
customer.

In `windmill`, `kwatts_s` keeps its meaning (the current output) and
`active`, `time` theirs: the writers update them as the windmills scripts
do, so the windmills read and write tests also run on this table.

### Facts (with `retain_history`)

| Table | Grain (unique key) | Rows per year | 20 years | Columns |
|---|---|---|---|---|
| `production` | windmill_id, hour | 8.76 M | 175 M | id, windmill_id, hour (DATETIME), kwh DECIMAL(10,3), wind_ms DECIMAL(5,2), status ENUM('ok','reduced','stopped','maintenance') |
| `consumption_day` | customer_id, day | 7.3 M | 146 M | id, customer_id, day (DATE), kwh DECIMAL(10,3), kwh_night, kwh_standard, kwh_peak DECIMAL(10,3), peak_kw DECIMAL(8,3) |
| `consumption_zone` | location_id, kind, hour | 17.5 M | 350 M | id, location_id, kind, hour, kwh DECIMAL(12,3), customers INT |

Secondary indexes for the live readers (by time, by customer, by
windmill), created as the windmills scripts create theirs.

`consumption_zone` at location grain is the largest table; a
`--zone_grain=region` option (20 regions: 0.7 M rows a year) keeps it
small on a test machine.

## Data

Deterministic (seeded) so that InnoDB and DuckDB results compare and runs
repeat:

- production: the windmill's capacity x a wind curve (season, hour of day,
  the location's wind class, a per-windmill noise from the seed), with
  `reduced` / `stopped` / `maintenance` hours;
- consumption: a profile per consumer kind (weekday / weekend, season,
  hour of day), times the customer's or zone's size, with noise from the
  seed; `consumption_zone` is consistent with `consumption_day` per day
  and location (the hourly profile spread of the day's total);
- prices: a few tariff changes per year and region, so the reports must
  find the tariff valid at each hour (a range join);
- causes the reports can find, built into the generator:
  - each region has a climate (`region.climate`): hot regions consume
    more on summer afternoons (air conditioning), cold ones on winter
    evenings (heating), temperate ones less of both;
  - consumer kinds have their own week and day: business and public on
    working days and office hours, industry flat with night shifts,
    residential mornings and evenings, more at weekends;
  - wind: stronger in winter and at night, scaled by the location's wind
    class; storms stop windmills (`stopped`, production 0) above a wind
    speed;
  - maintenance: planned days per windmill, and random failures more
    frequent with age (`installed`);
  - prices: peak bands cost more; prices rise over the 20 years, with
    occasional drops (a regulatory change);
  - customers move, change supplier, start and stop (`since`, `until`);
- contracts: customers change supplier over the years, shares summing to
  1 at any time.

## Preparing the data

1. `prepare`: creates the tables (`SECONDARY_ENGINE = duckdb`, the facts
   with `retain_history`) and loads 20 years into InnoDB (bulk inserts, in
   parallel by table and year).
2. `duckdb_load`: `ALTER TABLE ... SECONDARY_LOAD` of every table.
3. `archive`: purges, with the tag (`gtid_next =
   'AUTOMATIC:duckdb_avoid_purge'`), every fact row older than the live
   window (`--live_years`, default 1), month by month: InnoDB keeps one
   year, DuckDB all 20.

Load time, to measure, not to guess: at the defaults step 1 inserts about
670 M fact rows into InnoDB, step 2 copies them into DuckDB, step 3 deletes
about 640 M of them through the binary log with the tag (InnoDB deletes,
binary log writes, and the plugin's applier marking them archived). Many
hours, once. The first runs use `--years=1` (one live year, nothing to
archive) and `--years=2` (one year archived), time each step, and this
document records the extrapolation to 20 years. A direct import of history
into the DuckDB copy would avoid steps 1 and 3 for history (a plugin
feature, to note in DWL-14, provisioning).

## The workload (`run`)

Three classes of threads, each with its own counters:

| Class | Option | What a thread does |
|---|---|---|
| Writers | `--writer_threads` | advances a simulated clock (`--sim_hour_ms`: real milliseconds per simulated hour); per simulated hour inserts the production of every windmill (one multi-row INSERT) and the zone consumption; per simulated day the daily consumption of every customer; now and then a new tariff, a contract change, a new customer, a windmill retired; once a simulated month the purge of the month that leaves the live window |
| Live readers | `--live_threads` | point and short-range reads on InnoDB (below), as the windmills scripts do |
| Reporters | `--report_threads`, `--report_mode` (OFF, ON, FORCED), `--report_scope` (LIVE, FULL, MIXED) | one report per event, chosen among the list below |

### Live reads (InnoDB)

- L1 the last 24 hours of a windmill;
- L2 a customer's consumption of the current month and its bill (tariff
  of the day);
- L3 the open contracts of a customer;
- L4 the windmills of a location not producing now (`status <> 'ok'`);
- L5 a producer's production today.

### Requests and reports (DuckDB, or InnoDB as the baseline)

Two kinds, both named, each with its own counters:

- **requests** (`*q`): one subject (a customer, a producer, a region) over
  a date range: "what did customer 4711 consume and pay from March 2009
  to June 2011". Small results from a range scan of a fact. They show
  where offloading starts paying (`duckdb_offload_min_rows`): a short
  range stays on InnoDB, a long one goes to DuckDB, one in the history
  only DuckDB can answer;
- **reports**: the whole population, grouped and ranked.

The scope follows the range: inside the live window LIVE, otherwise FULL
(only DuckDB). The subject and the range are random (seeded) during a run,
or fixed by options for one specific question (below).

Grouped by who asks:

**Customers (`c`)**

| Name | Question | Exercises |
|---|---|---|
| cq1 | customer X: kWh and amount paid per month in [from, to] (kWh per band x the tariff valid that day + the contract premiums) | range join on validity, DECIMAL arithmetic |
| cq2 | customer X: the bill of one month, by band and by producer (contract share) | joins, GROUP BY band, ROLLUP |
| cq3 | customer X: this year against each earlier year and against the average of its kind in its region | LAG, AVG over a window partition |
| c1 | top 10 customers per region by yearly consumption | RANK over a window |
| c2 | quartiles of daily kWh per kind and year | NTILE |
| c3 | average price paid per kWh by kind, region and year (who pays most, and since when) | joins with the tariff, AVG of DECIMAL |

**Producers (`p`)**

| Name | Question | Exercises |
|---|---|---|
| pq1 | producer X: kWh produced and revenue per windmill in [from, to] | range join, SUM of DECIMAL |
| pq2 | producer X: missed production in [from, to]: capacity x hours minus produced, split by cause (maintenance, storm, failure, reduced) and its lost revenue | conditional aggregates |
| p1 | revenue per producer and year: production x contract shares x tariff | range join on validity |
| p2 | availability per model and age (installed year): share of hours by status | ratios, GROUP BY on expressions |
| p3 | windmills that dropped more than 20% from the previous year | filters on window results |
| p4 | market share of each producer per region and year, with its change | LAG, ratios over a window |
| p5 | lifetime totals per producer over 20 years (FULL only) | the history only DuckDB has |

**Areas (`a`): where, when, why**

| Name | Question | Exercises |
|---|---|---|
| aq1 | region X: consumption and production per day in [from, to] | join of two facts on the day |
| a1 | load profile: consumption per climate, kind, season and hour of day (summer afternoons in hot regions, winter evenings in cold ones) | GROUP BY on ENUM, HOUR(), CASE |
| a2 | the 10 peak hours per region and year, with season and climate | ROW_NUMBER over a window |
| a3 | supply balance per region and hour: produced minus consumed; deficit hours per month | joins, conditional counts |
| a4 | subtotals of consumption per region, location, kind | WITH ROLLUP, GROUPING() |
| a5 | 30-day moving average of production per location | AVG over a RANGE INTERVAL frame |
| a6 | weather effect: production per wind speed band and season, storm stops | CASE buckets, ratios |
| a7 | consumption of locations by name pattern (`LIKE 'Mál%'`) | LIKE under `_ci` |
| a8 | heating and cooling degree: consumption of a region's summer and winter against its spring and autumn, per year | conditional aggregates, LAG |

**Market (`m`)**

| Name | Question | Exercises |
|---|---|---|
| m1 | customers who changed supplier, with their suppliers' names in order | GROUP_CONCAT ordered, `_ci` names |
| m2 | customers started and stopped per year, kind and region (churn) | GROUP BY on YEAR(), ROLLUP |
| m3 | tariff history of a region: each price change with the previous price and the change in percent | LAG over validity |

### Choosing what runs

- `--reports=all` (default): every request and report, in turn or by
  weight;
- `--reports=cq1` one by name, `--reports=cq1,p1,a1` a list,
  `--reports=c,p` whole groups, `--reports=requests` or
  `--reports=reports` one kind; names and groups mix;
- `--report_weights=cq1:5,a1:1`: how often each runs (default all 1);
- `--report_scope=LIVE|FULL|MIXED`: which ranges the requests pick, and
  whether the reports run over the live window or 20 years;
- one specific question: `--reports=cq1 --customer=4711
  --from=2009-03-01 --to=2011-06-30` fixes the subject and the range
  (`--producer`, `--region` likewise); with `report_once`, the script runs
  it once, prints the result and where it ran (InnoDB or DuckDB) and its
  time, and with `--print_sql` the statement itself;
- `report_list`: prints the names, groups, questions and scopes.

Every request and report counts on its own (runs, run in DuckDB, errors,
average and p95 time), so a run of all of them still reports each one.

With `--report_mode=OFF` they run on InnoDB, which holds only the live
window: FULL-scope ones cannot run there; the script runs them over the
live window and says so (FULL shows a capability, not a speed).

## What is measured

- Writers: inserts per second, p95, the applier lag
  (`duckdb_apply_lag_seconds`, `_bytes`) through the run.
- Live readers: queries per second and p95, compared with a run without
  reporters (the reference: reporters must not slow them).
- Reporters: per report, runs, how many ran in DuckDB, errors, average
  time (the per-query summary of the sysbench-tpcc analytic threads).
- InnoDB size with one live year against 20 years (the gain of archiving),
  and the DuckDB repository size.
- Sysbench's CSV statistics (`--stats_format=csv`), as the windmills
  scripts, so benchmarktools reads them.

## Check (`duckdb_check`)

With the writers stopped and the applier caught up: row counts (InnoDB
against DuckDB live rows, DuckDB archived rows against the purge log),
and every report in LIVE scope run on InnoDB and in DuckDB, results
compared (under `duckdb_grouped_spelling = STRICT`). FULL-scope reports
have no InnoDB reference; they are checked against the archived counts.

## benchmarktools

New entries for `fill_sysbench_map.sh` (prepare, archive, run with each
class alone and together, OFF / ON / FORCED), same options style as the
windmills entries.

## Options (summary)

`--windmills`, `--producers`, `--customers`, `--locations`, `--regions`,
`--years` (20), `--live_years` (1), `--zone_grain` (location, region),
`--seed`, `--writer_threads`, `--live_threads`, `--report_threads`,
`--report_mode`, `--report_scope`, `--sim_hour_ms`, `--purge` (on, off),
`--duckdb` (on, off), plus sysbench's own.

## As implemented (2026-12-08)

Choices made while writing the scripts, for review:

- **Fact ids** are computed, not AUTO_INCREMENT: `production.id` = hour
  number x 1,000,000 + windmill id, `consumption_day.id` = day number x
  10,000,000 + customer id, `consumption_zone.id` = hour number x
  1,000,000 + place x 10 + kind (hour and day numbers from 1970-01-01).
  The primary key is time-ordered whatever the load order (prepare loads
  years in parallel), a day is a primary key range (the purge deletes by
  range, no index on the time), and prepare and the writers give the same
  id to the same row. The dimensions keep AUTO_INCREMENT under
  `--auto_inc`.
- **Hour bands** as proposed: fixed, night 00-07, peak 17-21, standard
  the rest; `consumption_day` stores kWh per band.
- **Producers' revenue** is a feed-in price: the hour's kWh at the
  industry tariff of the windmill's region, season and band (pq1, pq2,
  p1). Contracts decide what customers pay (the premium per kWh, by
  share), not what producers receive: two flows, both reported.
- **consumption_zone** has `region_id` and `location_id`; with
  `--zone_grain=region`, `location_id` is 0.
- Customers do not move (dropped from the causes): a move would change a
  customer's zone in the middle of its history.
- Writers split the locations among them, each with its customers and
  windmills, so the zone rows of a location come from one writer.
- `report_once` and `report_list` are commands; `duckdb_check` compares
  requests with subject 1 over the live window.

First measurements on a small set (6 regions, 20 windmills, 200
customers, 2 years, release build, HDD): 19 of 25 requests and reports
run in DuckDB with results identical to InnoDB's; the other six are
refused by the plugin (DWL-09 gaps, listed there) and answered by InnoDB
in LIVE scope.

## Open points

- Hour bands: fixed (implemented); per region in the tariff if wanted.
- The load time at the defaults: measured with `--years=1` and `--years=2`,
  then recorded here.
