-- Copyright (C) 2026-present Marco Tusa

-- This program is free software; you can redistribute it and/or modify
-- it under the terms of the GNU General Public License as published by
-- the Free Software Foundation; either version 2 of the License, or
-- (at your option) any later version.

-- This program is distributed in the hope that it will be useful,
-- but WITHOUT ANY WARRANTY; without even the implied warranty of
-- MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
-- GNU General Public License for more details.

-- You should have received a copy of the GNU General Public License
-- along with this program; if not, write to the Free Software
-- Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA 02110-1301 USA

-- -----------------------------------------------------------------------------
-- windmills_htap: options, schema and the commands other than run
-- (prepare, archive, duckdb_load, duckdb_unload, duckdb_check, report_list,
-- report_once, cleanup). See DESIGN.md and README.md in this directory.
-- -----------------------------------------------------------------------------

ffi = require("ffi")
pcall(ffi.cdef, [[
typedef uint32_t useconds_t;
int usleep(useconds_t useconds);
struct htap_timespec { long tv_sec; long tv_nsec; };
int clock_gettime(int clk_id, struct htap_timespec *tp);
]])

require("windmills_htap/htap_data")

if sysbench.cmdline.command == nil then
   error("Command is required. Supported commands: prepare, archive, duckdb_load, " ..
         "duckdb_unload, run, duckdb_check, report_list, report_once, cleanup, help")
end

sysbench.cmdline.options = {
   tables = {"Number of table sets (suffix 1..N)", 1},
   regions = {"Regions (at most 20)", 20},
   locations = {"Locations", 500},
   producers = {"Producers", 200},
   windmills = {"Windmills", 1000},
   customers = {"Customers", 20000},
   first_year = {"First year of the prepared data", 2006},
   years = {"Years of prepared data", 20},
   live_years = {"Years kept in InnoDB (the live window); archive purges the older ones", 1},
   zone_grain = {"consumption_zone per location or per region (location, region)", "location"},
   seed = {"Seed of the data generator", 1},
   auto_inc = {"AUTO_INCREMENT id on the dimensions; without it the writers add no customers or windmills", true},
   skip_trx = {"Writers run each statement in autocommit, no explicit transactions", false},
   create_secondary = {"Create the secondary indexes of the live reads", true},
   create_indexes_before_dataload = {"Create the secondary indexes before loading the data", true},
   mysql_storage_engine = {"Storage engine, if MySQL is used", "innodb"},
   mysql_table_options = {"Table options", "CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"},
   report_loaded_rows_every = {"prepare: print a line every N fact rows inserted (0: off)", 0},
   reconnect = {"Reconnect after every N events (0: never)", 0},
   stats_format = {"Statistics format (human, csv, json)", "human"},
   duckdb = {"Tables with SECONDARY_ENGINE=duckdb, tagged purges (on, off)", "on"},
   history_undo_days = {"history_undo_days of the history tables (0: none)", 0},
   purge = {"Writers purge the month leaving the live window (on, off)", "on"},
   writer_threads = {"Threads (the first N of --threads) that write", 1},
   live_threads = {"Threads (after the writers) that run live reads on InnoDB", 1},
   report_threads = {"Threads (the last N) that run requests and reports", 1},
   report_mode = {"use_secondary_engine of the report threads (ON, FORCED, OFF)", "ON"},
   report_scope = {"Scope of requests and reports (LIVE, FULL, MIXED)", "LIVE"},
   report_wait_applied = {"Reports wait for the binlog applier (on, off)", "off"},
   reports = {"Requests and reports to run: all, names, groups (c, p, a, m), requests, reports; comma separated", "all"},
   report_weights = {"Weights, e.g. cq1:5,a1:2 (default 1 each)", ""},
   customer = {"report_once / fixed subject: customer id (0: random)", 0},
   producer = {"report_once / fixed subject: producer id (0: random)", 0},
   region = {"report_once / fixed subject: region id (0: random)", 0},
   from = {"report_once / fixed range: first day (YYYY-MM-DD, empty: random)", ""},
   to = {"report_once / fixed range: day after the last (YYYY-MM-DD, empty: random)", ""},
   print_sql = {"report_once: print the statements", false},
   print_rows = {"report_once: rows printed per statement", 20},
   sim_hour_ms = {"Writers: real milliseconds per simulated hour (0: as fast as possible)", 1000},
   duckdb_check_reports = {"duckdb_check: reports compared (same syntax as --reports)", "all"},
   duckdb_unload_history = {"duckdb_unload: also unload the history copies, deleting their archived rows (on, off)", "off"},
}

local floor = math.floor

function opt_num(name) return tonumber(sysbench.opt[name]) end
function duckdb_on() return sysbench.opt.duckdb == "on" end

local clock_ts = ffi.new("struct htap_timespec")
function now_s()
   ffi.C.clock_gettime(1, clock_ts)
   return tonumber(clock_ts.tv_sec) + tonumber(clock_ts.tv_nsec) / 1e9
end
function sleep_ms(ms)
   if ms > 0 then ffi.C.usleep(floor(ms * 1000)) end
end

function error_text(e)
   if type(e) == "table" then
      return tostring(e.sql_errmsg or e.errmsg or e.message or "error")
   end
   return tostring(e)
end

-- The options are parsed after the script is loaded: each command and
-- thread configures the generator first.
function configure()
   if not CONFIGURED then
      htap_configure(sysbench.opt)
      CONFIGURED = true
   end
end

-- Schema ---------------------------------------------------------------------

DIMENSIONS = {"region", "location", "producer", "windmill", "customer", "tariff", "contract"}
FACTS = {"production", "consumption_day", "consumption_zone"}
-- Tables whose DuckDB copy keeps the history (retain_history).
HISTORY = {production = true, consumption_day = true, consumption_zone = true,
           tariff = true, contract = true}
ALL_TABLES = {"region", "location", "producer", "windmill", "customer", "tariff",
              "contract", "production", "consumption_day", "consumption_zone"}

local function enum(list)
   local q = {}
   for i, v in ipairs(list) do q[i] = "'" .. v .. "'" end
   return "ENUM(" .. table.concat(q, ",") .. ")"
end

local function table_options(base)
   local opt = "/*! ENGINE = " .. sysbench.opt.mysql_storage_engine .. " */ " ..
               (sysbench.opt.mysql_table_options or "")
   if duckdb_on() then
      opt = opt .. " SECONDARY_ENGINE=duckdb"
      if HISTORY[base] then
         local attr = '{"retain_history": true'
         if opt_num("history_undo_days") > 0 then
            attr = attr .. ', "history_undo_days": ' .. sysbench.opt.history_undo_days
         end
         opt = opt .. " SECONDARY_ENGINE_ATTRIBUTE='" .. attr .. "}'"
      end
   end
   return opt
end

local function dim_id()
   return sysbench.opt.auto_inc and "BIGINT NOT NULL AUTO_INCREMENT" or "BIGINT NOT NULL"
end

local KIND_ENUM = enum(KINDS)

local CREATE = {
   region = [[
  `id` %ID%,
  `name` VARCHAR(50) NOT NULL,
  `continent` VARCHAR(50) NOT NULL,
  `timezone` VARCHAR(50) NOT NULL,
  `climate` ENUM('hot','temperate','cold') NOT NULL,
  PRIMARY KEY (`id`)]],
   location = [[
  `id` %ID%,
  `region_id` BIGINT NOT NULL,
  `name` VARCHAR(50) NOT NULL,
  `latitude` DECIMAL(9,6) NOT NULL,
  `longitude` DECIMAL(9,6) NOT NULL,
  `wind_class` TINYINT NOT NULL,
  `continent` VARCHAR(50) NOT NULL,
  PRIMARY KEY (`id`)]],
   producer = [[
  `id` %ID%,
  `uuid` CHAR(36) NOT NULL,
  `name` VARCHAR(60) NOT NULL,
  `country` VARCHAR(50) NOT NULL,
  `kind` ENUM('cooperative','utility','private','municipal') NOT NULL,
  `since` DATE NOT NULL,
  `active` SMALLINT UNSIGNED NOT NULL DEFAULT '1',
  PRIMARY KEY (`id`)]],
   windmill = [[
  `id` %ID%,
  `uuid` CHAR(36) NOT NULL,
  `millid` SMALLINT NOT NULL,
  `kwatts_s` INT NOT NULL,
  `date` DATE NOT NULL,
  `location` VARCHAR(50) NOT NULL,
  `continent` VARCHAR(50) NOT NULL,
  `active` SMALLINT UNSIGNED NOT NULL DEFAULT '1',
  `time` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  `strrecordtype` CHAR(3) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  `producer_id` BIGINT NOT NULL,
  `location_id` BIGINT NOT NULL,
  `model` VARCHAR(20) NOT NULL,
  `capacity_kw` INT NOT NULL,
  `hub_height_m` SMALLINT NOT NULL,
  `rotor_m` SMALLINT NOT NULL,
  `latitude` DECIMAL(9,6) NOT NULL,
  `longitude` DECIMAL(9,6) NOT NULL,
  `installed` DATE NOT NULL,
  `retired` DATE NULL,
  `last_maintenance` DATE NULL,
  `status` ENUM('ok','reduced','stopped','maintenance') NOT NULL DEFAULT 'ok',
  PRIMARY KEY (`id`)]],
   customer = [[
  `id` %ID%,
  `uuid` CHAR(36) NOT NULL,
  `name` VARCHAR(60) NOT NULL,
  `kind` %KIND% NOT NULL,
  `location_id` BIGINT NOT NULL,
  `since` DATE NOT NULL,
  `until` DATE NULL,
  `active` SMALLINT UNSIGNED NOT NULL DEFAULT '1',
  PRIMARY KEY (`id`)]],
   tariff = [[
  `id` %ID%,
  `region_id` BIGINT NOT NULL,
  `kind` %KIND% NOT NULL,
  `season` ENUM('winter','spring','summer','autumn') NOT NULL,
  `band` ENUM('night','standard','peak') NOT NULL,
  `price_kwh` DECIMAL(8,5) NOT NULL,
  `valid_from` DATE NOT NULL,
  `valid_to` DATE NOT NULL,
  PRIMARY KEY (`id`)]],
   contract = [[
  `id` %ID%,
  `customer_id` BIGINT NOT NULL,
  `producer_id` BIGINT NOT NULL,
  `share` DECIMAL(5,4) NOT NULL,
  `premium_kwh` DECIMAL(8,5) NOT NULL,
  `valid_from` DATE NOT NULL,
  `valid_to` DATE NOT NULL,
  PRIMARY KEY (`id`)]],
   production = [[
  `id` BIGINT NOT NULL,
  `windmill_id` BIGINT NOT NULL,
  `hour` DATETIME NOT NULL,
  `kwh` DECIMAL(10,3) NOT NULL,
  `wind_ms` DECIMAL(5,2) NOT NULL,
  `status` ENUM('ok','reduced','stopped','maintenance') NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_grain` (`windmill_id`, `hour`)]],
   consumption_day = [[
  `id` BIGINT NOT NULL,
  `customer_id` BIGINT NOT NULL,
  `day` DATE NOT NULL,
  `kwh` DECIMAL(10,3) NOT NULL,
  `kwh_night` DECIMAL(10,3) NOT NULL,
  `kwh_standard` DECIMAL(10,3) NOT NULL,
  `kwh_peak` DECIMAL(10,3) NOT NULL,
  `peak_kw` DECIMAL(8,3) NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_grain` (`customer_id`, `day`)]],
   consumption_zone = [[
  `id` BIGINT NOT NULL,
  `region_id` BIGINT NOT NULL,
  `location_id` BIGINT NOT NULL,
  `kind` %KIND% NOT NULL,
  `hour` DATETIME NOT NULL,
  `kwh` DECIMAL(12,3) NOT NULL,
  `customers` INT NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_grain` (`location_id`, `kind`, `hour`, `region_id`)]],
}

-- Secondary indexes of the live reads, in the windmills style.
local INDEXES = {
   windmill = {"CREATE INDEX kuuid_x ON %s(uuid)", "CREATE INDEX millid_x ON %s(millid)",
               "CREATE INDEX IDX_producer ON %s(producer_id)",
               "CREATE INDEX IDX_location ON %s(location_id, status)"},
   customer = {"CREATE INDEX IDX_location ON %s(location_id)"},
   contract = {"CREATE INDEX IDX_customer ON %s(customer_id, valid_to)"},
   tariff = {"CREATE INDEX IDX_region ON %s(region_id, kind, season, band, valid_from)"},
}

function create_indexes(con, base, n)
   if not sysbench.opt.create_secondary then return end
   for _, q in ipairs(INDEXES[base] or {}) do
      con:query(string.format(q, base .. n))
   end
end

function create_table(con, base, n)
   local body = CREATE[base]:gsub("%%ID%%", dim_id()):gsub("%%KIND%%", KIND_ENUM)
   con:query(string.format("CREATE TABLE IF NOT EXISTS `%s%d` (\n%s\n) %s",
                           base, n, body, table_options(base)))
end

-- Purges: rows deleted per table, for duckdb_check (InnoDB only).
function create_purge_log(con)
   con:query([[CREATE TABLE IF NOT EXISTS htap_purge_log (
                 id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
                 tbl VARCHAR(64) NOT NULL,
                 rows_deleted BIGINT NOT NULL,
                 tagged TINYINT NOT NULL,
                 logged_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP)]])
end

-- prepare ----------------------------------------------------------------------

local function bulk(con, prefix)
   con:bulk_insert_init(prefix)
   return function(values) con:bulk_insert_next(values) end
end

local function load_dimensions(con, n)
   local t0 = now_s()
   local add = bulk(con, "INSERT INTO region" .. n .. " (id, name, continent, timezone, climate) VALUES")
   for r = 1, G.regions do
      local x = region(r)
      add(string.format("(%d,'%s','%s','%s','%s')", r, x.name, x.continent, x.timezone, x.climate))
   end
   con:bulk_insert_done()

   add = bulk(con, "INSERT INTO location" .. n .. " (id, region_id, name, latitude, longitude, wind_class, continent) VALUES")
   for l = 1, G.locations do
      local x = location(l)
      add(string.format("(%d,%d,'%s',%s,%s,%d,'%s')", l, x.region_id, x.name, x.latitude,
                        x.longitude, x.wind_class, x.continent))
   end
   con:bulk_insert_done()

   add = bulk(con, "INSERT INTO producer" .. n .. " (id, uuid, name, country, kind, since, active) VALUES")
   for p = 1, G.producers do
      local x = producer(p)
      add(string.format("(%d,'%s','%s','%s','%s','%s',1)", p, x.uuid, x.name, x.country,
                        PRODUCER_KINDS[x.kind], sql_day(x.since)))
   end
   con:bulk_insert_done()

   -- The windmills as they are at the end of the prepared data.
   add = bulk(con, "INSERT INTO windmill" .. n .. " (id, uuid, millid, kwatts_s, date, location, continent, active, " ..
                   "strrecordtype, producer_id, location_id, model, capacity_kw, hub_height_m, rotor_m, latitude, " ..
                   "longitude, installed, retired, status) VALUES")
   for w = 1, G.windmills do
      local m = windmill(w)
      local retired = m.retired ~= nil and m.retired < G.end_day
      add(string.format("(%d,'%s',%d,0,'%s','%s','%s',%d,'%s',%d,%d,'%s',%d,%d,%d,%s,%s,'%s',%s,'%s')",
                        w, m.uuid, m.millid, sql_day(m.installed), m.location, m.continent,
                        retired and 0 or 1, m.strrecordtype, m.producer_id, m.location_id, m.model,
                        m.capacity_kw, m.hub_height_m, m.rotor_m, m.latitude, m.longitude,
                        sql_day(m.installed), retired and ("'" .. sql_day(m.retired) .. "'") or "NULL",
                        retired and "stopped" or "ok"))
   end
   con:bulk_insert_done()

   add = bulk(con, "INSERT INTO customer" .. n .. " (id, uuid, name, kind, location_id, since, until, active) VALUES")
   for c = 1, G.customers do
      local x = customer(c)
      local stopped = x.until_day ~= nil and x.until_day < G.end_day
      add(string.format("(%d,'%s','%s','%s',%d,'%s',%s,%d)", c, x.uuid, x.name, KINDS[x.kind],
                        x.location_id, sql_day(x.since),
                        x.until_day ~= nil and ("'" .. sql_day(x.until_day) .. "'") or "NULL",
                        stopped and 0 or 1))
   end
   con:bulk_insert_done()

   add = bulk(con, "INSERT INTO tariff" .. n .. " (region_id, kind, season, band, price_kwh, valid_from, valid_to) VALUES")
   for r = 1, G.regions do
      for _, v in ipairs(tariff_versions(r)) do
         for _, row in ipairs(v.rows) do
            add(string.format("(%d,'%s','%s','%s',%s,'%s','%s')", r, KINDS[row.kind], SEASONS[row.season],
                              BANDS[row.band], row.price, sql_day(v.valid_from), sql_day(v.valid_to)))
         end
      end
   end
   con:bulk_insert_done()

   add = bulk(con, "INSERT INTO contract" .. n .. " (customer_id, producer_id, share, premium_kwh, valid_from, valid_to) VALUES")
   for c = 1, G.customers do
      for _, k in ipairs(contracts(c)) do
         add(string.format("(%d,%d,%s,%s,'%s','%s')", k.customer_id, k.producer_id, k.share,
                           k.premium_kwh, sql_day(k.valid_from), sql_day(k.valid_to)))
      end
   end
   con:bulk_insert_done()
   print(string.format("set %d: dimensions loaded (%.0f s)", n, now_s() - t0))
end

function production_values(m, z, h)
   local kwh, wind, status = production_hour(m, z, h)
   if kwh == nil then return nil end
   return string.format("(%d,%d,'%s',%s,%.2f,'%s')", production_id(z * 24 + h, m.id), m.id,
                        hour_string(z, h), d3(kwh), wind, STATUSES[status]), kwh, status
end

local function load_production(con, n, year)
   local t0 = now_s()
   local from = math.max(days_from_civil(year, 1, 1), G.first_day)
   local to = math.min(days_from_civil(year + 1, 1, 1), G.end_day)
   local add = bulk(con, "INSERT INTO production" .. n .. " (id, windmill_id, hour, kwh, wind_ms, status) VALUES")
   local rows = 0
   local every = opt_num("report_loaded_rows_every")
   for z = from, to - 1 do
      for h = 0, 23 do
         for w = 1, G.windmills do
            local v = production_values(windmill(w), z, h)
            if v ~= nil then
               add(v)
               rows = rows + 1
               if every > 0 and rows % every == 0 then
                  print(string.format("production%d %d: %d rows", n, year, rows))
               end
            end
         end
      end
   end
   con:bulk_insert_done()
   print(string.format("production%d %d: %d rows (%.0f s)", n, year, rows, now_s() - t0))
end

-- A day of consumption for a list of customers: the consumption_day rows and
-- the zone totals (place -> kind -> {kwh, customers, profile}).
function consumption_of_day(customers, z, add_day)
   local zones = {}
   for _, cu in ipairs(customers) do
      local kwh, p = customer_day(cu, z)
      if kwh ~= nil then
         local b = p.bands
         -- The bands are rounded and the total is their sum, so that the
         -- reports' per-band and total sums agree exactly.
         local kn, ks, kp = d3(kwh * b[1]), d3(kwh * b[2]), d3(kwh * b[3])
         local total = string.format("%.3f", tonumber(kn) + tonumber(ks) + tonumber(kp))
         add_day(string.format("(%d,%d,'%s',%s,%s,%s,%s,%s)", consumption_day_id(z, cu.id), cu.id,
                               day_info(z).s, total, kn, ks, kp, d3(peak_kw(cu, z, kwh, p))))
         local place = G.zone_by_region and cu.region_id or cu.location_id
         local zp = zones[place]
         if zp == nil then zp = {}; zones[place] = zp end
         local zk = zp[cu.kind]
         if zk == nil then
            zk = {kwh = 0, customers = 0, profile = p, region_id = cu.region_id}
            zp[cu.kind] = zk
         end
         zk.kwh = zk.kwh + kwh
         zk.customers = zk.customers + 1
      end
   end
   return zones
end

-- The zone rows of one hour, in id order.
function zone_values(zones, z, h, add_zone)
   local places = {}
   for place in pairs(zones) do places[#places + 1] = place end
   table.sort(places)
   local hs = hour_string(z, h)
   for _, place in ipairs(places) do
      for kind = 1, 4 do
         local zk = zones[place][kind]
         if zk ~= nil then
            add_zone(string.format("(%d,%d,%d,'%s','%s',%s,%d)",
                                   consumption_zone_id(z * 24 + h, place, kind), zk.region_id,
                                   G.zone_by_region and 0 or place, KINDS[kind], hs,
                                   d3(zk.kwh * zk.profile[h]), zk.customers))
         end
      end
   end
end

local function load_consumption(con, con2, n, year)
   local t0 = now_s()
   local from = math.max(days_from_civil(year, 1, 1), G.first_day)
   local to = math.min(days_from_civil(year + 1, 1, 1), G.end_day)
   local all = {}
   for c = 1, G.customers do all[c] = customer(c) end
   local add_day = bulk(con, "INSERT INTO consumption_day" .. n ..
                        " (id, customer_id, day, kwh, kwh_night, kwh_standard, kwh_peak, peak_kw) VALUES")
   local add_zone = bulk(con2, "INSERT INTO consumption_zone" .. n ..
                         " (id, region_id, location_id, kind, hour, kwh, customers) VALUES")
   for z = from, to - 1 do
      local zones = consumption_of_day(all, z, add_day)
      for h = 0, 23 do zone_values(zones, z, h, add_zone) end
   end
   con:bulk_insert_done()
   con2:bulk_insert_done()
   print(string.format("consumption%d %d (%.0f s)", n, year, now_s() - t0))
end

-- Units of work: per set the dimensions, then a year of production and a
-- year of consumption; unit k runs in thread (k - 1) % threads.
function cmd_prepare()
   configure()
   local drv = sysbench.sql.driver()
   local con = drv:connect()
   local con2 = drv:connect()
   if sysbench.tid == 0 then create_purge_log(con) end
   for n = 1, opt_num("tables") do
      for _, base in ipairs(ALL_TABLES) do
         create_table(con, base, n)
      end
   end
   -- Every thread creates the tables (IF NOT EXISTS); the indexes come from
   -- the thread that loads the dimensions, before or after its load.
   local units = {}
   for n = 1, opt_num("tables") do
      units[#units + 1] = {n, "dimensions"}
      for y = G.first_year, G.first_year + G.years - 1 do
         units[#units + 1] = {n, "production", y}
         units[#units + 1] = {n, "consumption", y}
      end
   end
   for k, u in ipairs(units) do
      if (k - 1) % sysbench.opt.threads == sysbench.tid then
         if u[2] == "dimensions" then
            if sysbench.opt.create_indexes_before_dataload then
               for _, base in ipairs(DIMENSIONS) do create_indexes(con, base, u[1]) end
            end
            load_dimensions(con, u[1])
            if not sysbench.opt.create_indexes_before_dataload then
               for _, base in ipairs(DIMENSIONS) do create_indexes(con, base, u[1]) end
            end
         elseif u[2] == "production" then
            load_production(con, u[1], u[3])
         else
            load_consumption(con, con2, u[1], u[3])
         end
      end
   end
   con2:disconnect()
   con:disconnect()
end

-- Purges -------------------------------------------------------------------------

-- The first day of the live window when the clock is at day z: the first of
-- the month, live_years before.
function window_start(z)
   local di = day_info(z)
   return days_from_civil(di.y - G.live_years, di.m, 1)
end

local function log_purge(con, tbl, rows, tagged)
   if rows > 0 then
      con:query(string.format("INSERT INTO htap_purge_log (tbl, rows_deleted, tagged) VALUES ('%s', %d, %d)",
                              tbl, rows, tagged and 1 or 0))
   end
end

local function tagged_delete(con, tbl, where)
   local tagged = duckdb_on()
   if tagged then con:query("SET gtid_next = 'AUTOMATIC:duckdb_avoid_purge'") end
   con:query("BEGIN")
   con:query("DELETE FROM " .. tbl .. " WHERE " .. where)
   local rows = tonumber(con:query_row("SELECT ROW_COUNT()"))
   con:query("COMMIT")
   if tagged then con:query("SET gtid_next = 'AUTOMATIC'") end
   log_purge(con, tbl, rows, tagged)
   return rows
end

-- Purge day z of the facts of set n (a primary key range each), with the
-- tag: InnoDB deletes, DuckDB keeps them archived.
function purge_day(con, n, z)
   local h0, h1 = z * 24, z * 24 + 24
   local rows = tagged_delete(con, "production" .. n, string.format("id >= %d AND id < %d",
                              production_id(h0, 0), production_id(h1, 0)))
   rows = rows + tagged_delete(con, "consumption_day" .. n, string.format("id >= %d AND id < %d",
                               consumption_day_id(z, 0), consumption_day_id(z + 1, 0)))
   rows = rows + tagged_delete(con, "consumption_zone" .. n, string.format("id >= %d AND id < %d",
                               consumption_zone_id(h0, 0, 0), consumption_zone_id(h1, 0, 0)))
   return rows
end

-- The tariff and contract versions that ended before the window.
function purge_versions(con, n, start)
   local s = sql_day(start)
   return tagged_delete(con, "tariff" .. n, "valid_to <= '" .. s .. "'") +
          tagged_delete(con, "contract" .. n, "valid_to <= '" .. s .. "'")
end

-- archive: purges every fact row older than the live window, a day per
-- transaction, sets in parallel (one set per thread), oldest first.
function cmd_archive()
   configure()
   local drv = sysbench.sql.driver()
   local con = drv:connect()
   if sysbench.tid == 0 then create_purge_log(con) end
   local start = window_start(G.end_day)
   for n = sysbench.tid + 1, opt_num("tables"), sysbench.opt.threads do
      local t0 = now_s()
      local first = tonumber(con:query_row("SELECT MIN(id) FROM production" .. n))
      local z = first and floor(floor(first / 1000000) / 24) or start
      local rows, last_year = 0, nil
      while z < start do
         rows = rows + purge_day(con, n, z)
         local y = day_info(z).y
         if y ~= last_year then
            print(string.format("archive set %d: %d (%d rows so far, %.0f s)", n, y, rows, now_s() - t0))
            last_year = y
         end
         z = z + 1
      end
      rows = rows + purge_versions(con, n, start)
      print(string.format("archive set %d: done, %d rows purged before %s (%.0f s)", n, rows,
                          sql_day(start), now_s() - t0))
   end
   con:disconnect()
end

-- duckdb_load / duckdb_unload ---------------------------------------------------

function cmd_duckdb_load()
   configure()
   local drv = sysbench.sql.driver()
   local con = drv:connect()
   for n = sysbench.tid + 1, opt_num("tables"), sysbench.opt.threads do
      for _, base in ipairs(ALL_TABLES) do
         local t0 = now_s()
         con:query("ALTER TABLE " .. base .. n .. " SECONDARY_LOAD")
         print(string.format("loaded %s%d into DuckDB (%.1f s)", base, n, now_s() - t0))
      end
   end
   con:disconnect()
end

local function duckdb_can_list(con)
   return tonumber(con:query_row(
      "SELECT COUNT(*) FROM information_schema.USER_PRIVILEGES WHERE PRIVILEGE_TYPE = 'PROCESS'")) > 0
end

-- As sysbench-tpcc's duckdb_unload: a history copy holds the only copy of
-- the archived rows; it is unloaded only with --duckdb_unload_history=on.
function cmd_duckdb_unload()
   configure()
   local drv = sysbench.sql.driver()
   local con = drv:connect()
   local with_history = sysbench.opt.duckdb_unload_history == "on"
   local can_list = duckdb_can_list(con)
   if with_history then con:query("SET SESSION duckdb_unload_history_confirm = ON") end
   for n = sysbench.tid + 1, opt_num("tables"), sysbench.opt.threads do
      for _, base in ipairs(ALL_TABLES) do
         local name = base .. n
         local loaded = true
         if can_list then
            loaded = con:query_row(string.format(
               "SELECT COUNT(*) FROM information_schema.DUCKDB_TABLES " ..
               "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '%s'", name)) ~= "0"
         end
         if not loaded then
            print(name .. " has no DuckDB copy: nothing to unload")
         elseif HISTORY[base] and not with_history then
            print(name .. " skipped: its copy holds the archived rows; " ..
                  "--duckdb_unload_history=on unloads it and deletes them")
         else
            local ok, err = pcall(function() con:query("ALTER TABLE " .. name .. " SECONDARY_UNLOAD") end)
            if ok then
               print("unloaded " .. name)
            elseif error_text(err):find("is not loaded in secondary engine", 1, true) then
               print(name .. " has no DuckDB copy: nothing to unload")
            else
               print(name .. " not unloaded: " .. error_text(err))
            end
         end
      end
   end
   if with_history then
      con:query("SET SESSION duckdb_unload_history_confirm = OFF")
      if sysbench.tid == 0 then pcall(function() con:query("TRUNCATE TABLE htap_purge_log") end) end
   end
   con:disconnect()
end

function cleanup()
   configure()
   local drv = sysbench.sql.driver()
   local con = drv:connect()
   for n = 1, opt_num("tables") do
      for _, base in ipairs(ALL_TABLES) do
         print(string.format("Dropping table '%s%d'...", base, n))
         con:query("DROP TABLE IF EXISTS " .. base .. n)
      end
   end
   con:query("DROP TABLE IF EXISTS htap_purge_log")
end

sysbench.cmdline.commands = {
   prepare = {cmd_prepare, sysbench.cmdline.PARALLEL_COMMAND},
   archive = {cmd_archive, sysbench.cmdline.PARALLEL_COMMAND},
   duckdb_load = {cmd_duckdb_load, sysbench.cmdline.PARALLEL_COMMAND},
   duckdb_unload = {cmd_duckdb_unload, sysbench.cmdline.PARALLEL_COMMAND},
   duckdb_check = {function() cmd_duckdb_check() end},
   report_list = {function() cmd_report_list() end},
   report_once = {function() cmd_report_once() end},
}
