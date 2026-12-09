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
-- windmills_htap: the run (writers, live readers, reporters) and the
-- commands that read (duckdb_check, report_list, report_once).
--
-- Threads: the first --writer_threads write, the next --live_threads run
-- live reads on InnoDB, the last --report_threads run requests and reports.
-- -----------------------------------------------------------------------------

require("windmills_htap/htap_reports")

local floor = math.floor

local function rand(lo, hi) return sysbench.rand.uniform(lo, hi) end

local function percentile(list, p)
   if #list == 0 then return 0 end
   table.sort(list)
   return list[math.max(1, math.ceil(#list * p))]
end

local function status(con, name, scope)
   local _, v = con:query_row("SHOW " .. (scope or "GLOBAL") .. " STATUS LIKE '" .. name .. "'")
   return v
end

-- The newest hour in production (hours since 1970-01-01), from its id.
function current_hour(con, n)
   local id = tonumber(con:query_row("SELECT MAX(id) FROM production" .. n))
   if id == nil then return G.end_day * 24 - 1 end
   return floor(id / 1000000)
end

-- Thread classes ----------------------------------------------------------------

function thread_class()
   local w, l = opt_num("writer_threads"), opt_num("live_threads")
   if sysbench.tid < w then return "writer" end
   if sysbench.tid < w + l then return "live" end
   return "report"
end

local function check_thread_layout()
   local sum = opt_num("writer_threads") + opt_num("live_threads") + opt_num("report_threads")
   if sum ~= sysbench.opt.threads then
      error(string.format("--threads (%d) must be --writer_threads + --live_threads + --report_threads (%d)",
                          sysbench.opt.threads, sum))
   end
end

-- Writers -------------------------------------------------------------------------

local W = {}

local function new_customer(con, n, loc, z)
   local l = location(loc)
   local kind = rnd_int(1, 4, HTAP_SALT_WRITER, 10, loc, z)
   local name = "New " .. KINDS[kind] .. " " .. loc .. "-" .. z
   con:query(string.format("INSERT INTO customer%d (uuid, name, kind, location_id, since, until, active) " ..
                           "VALUES (UUID(), '%s', '%s', %d, '%s', NULL, 1)",
                           n, name, KINDS[kind], loc, day_info(z).s))
   local id = tonumber(con:query_row("SELECT LAST_INSERT_ID()"))
   local cu = {id = id, kind = kind, location_id = loc, region_id = l.region_id,
               climate = CLIMATES[REGIONS[l.region_id][4]], since = z,
               size = ({12, 220, 5000, 600})[kind] * (0.5 + rnd(HTAP_SALT_WRITER, 11, loc, z) * 1.5)}
   return cu
end

local function new_contracts(con, n, c, z)
   local k = rnd_int(1, 3, HTAP_SALT_WRITER, 12, c, z)
   local shares = ({{"1.0000"}, {"0.6000", "0.4000"}, {"0.5000", "0.3000", "0.2000"}})[k]
   for i = 1, k do
      con:query(string.format("INSERT INTO contract%d (customer_id, producer_id, share, premium_kwh, valid_from, valid_to) " ..
                              "VALUES (%d, %d, %s, %.5f, '%s', '%s')", n, c,
                              rnd_int(1, G.producers, HTAP_SALT_WRITER, 13 + i, c, z), shares[i],
                              rnd(HTAP_SALT_WRITER, 17, c, z) * 0.02, day_info(z).s, OPEN_END))
   end
end

local function close_contracts(con, n, c, z)
   con:query(string.format("UPDATE contract%d SET valid_to = '%s' WHERE customer_id = %d AND valid_to = '%s'",
                           n, day_info(z).s, c, OPEN_END))
end

-- The day's changes of the writer's locations: customers that stop,
-- change supplier or start, windmills retired; and for the first writer of
-- a set, the tariff versions and the monthly purge.
local function daily_changes(con, z)
   local n = W.set
   local s = day_info(z).s
   for _, cu in ipairs(W.customers) do
      if customer_active(cu, z) then
         if rnd(HTAP_SALT_WRITER, 1, cu.id, z) < 1 / (365 * 15) then
            con:query(string.format("UPDATE customer%d SET until = '%s', active = 0 WHERE id = %d", n, s, cu.id))
            close_contracts(con, n, cu.id, z)
            cu.until_day = z
            W.stats.events = W.stats.events + 1
         elseif rnd(HTAP_SALT_WRITER, 2, cu.id, z) < 1 / (365 * 5) then
            close_contracts(con, n, cu.id, z)
            new_contracts(con, n, cu.id, z)
            W.stats.events = W.stats.events + 1
         end
      end
   end
   if sysbench.opt.auto_inc then
      for _, loc in ipairs(W.locations) do
         if rnd(HTAP_SALT_WRITER, 3, loc, z) < 0.02 then
            local cu = new_customer(con, n, loc, z)
            new_contracts(con, n, cu.id, z)
            W.customers[#W.customers + 1] = cu
            W.stats.events = W.stats.events + 1
         end
      end
   end
   for _, m in ipairs(W.windmills) do
      if m.retired == nil and z >= m.installed and rnd(HTAP_SALT_WRITER, 4, m.id, z) < 1 / (365 * 25) then
         con:query(string.format("UPDATE windmill%d SET retired = '%s', active = 0, status = 'stopped' WHERE id = %d",
                                 n, s, m.id))
         m.retired = z
         W.stats.events = W.stats.events + 1
      end
   end
   if W.rank ~= 0 then return end
   local di = day_info(z)
   if di.d == 1 and (di.m == 1 or (di.m == 7 and rnd(HTAP_SALT_WRITER, 6, di.y) < 0.3)) then
      for r = 1, G.regions do
         local factor = rnd(HTAP_SALT_WRITER, 7, r, z) < 0.08 and 0.90 or (1.01 + rnd(HTAP_SALT_WRITER, 8, r, z) * 0.04)
         con:query(string.format("UPDATE tariff%d SET valid_to = '%s' WHERE region_id = %d AND valid_to = '%s'",
                                 n, s, r, OPEN_END))
         con:query(string.format("INSERT INTO tariff%d (region_id, kind, season, band, price_kwh, valid_from, valid_to) " ..
                                 "SELECT region_id, kind, season, band, ROUND(price_kwh * %.4f, 5), '%s', '%s' " ..
                                 "FROM tariff%d WHERE region_id = %d AND valid_to = '%s'",
                                 n, factor, s, OPEN_END, n, r, s))
      end
      W.stats.events = W.stats.events + 1
   end
end

local function monthly_purge(con, z)
   if sysbench.opt.purge ~= "on" or W.rank ~= 0 or day_info(z).d ~= 1 then return end
   local n = W.set
   local start = window_start(z)
   local first = tonumber(con:query_row("SELECT MIN(id) FROM production" .. n))
   if first == nil then return end
   local t0 = now_s()
   local rows = 0
   for d = floor(floor(first / 1000000) / 24), start - 1 do
      rows = rows + purge_day(con, n, d)
   end
   rows = rows + purge_versions(con, n, start)
   W.stats.purged = W.stats.purged + rows
   W.stats.purge_time = W.stats.purge_time + (now_s() - t0)
end

local function writer_init(con)
   local writers = opt_num("writer_threads")
   local sets = opt_num("tables")
   W.set = sysbench.tid % sets + 1
   W.rank = floor(sysbench.tid / sets)
   local of_set = floor((writers - W.set) / sets) + 1   -- writers on this set
   W.locations, W.customers, W.windmills = {}, {}, {}
   local mine = {}
   for l = 1, G.locations do
      if (l - 1) % of_set == W.rank then
         W.locations[#W.locations + 1] = l
         mine[l] = true
      end
   end
   for c = 1, G.customers do
      local cu = customer(c)
      if mine[cu.location_id] then W.customers[#W.customers + 1] = cu end
   end
   for w = 1, G.windmills do
      local m = windmill(w)
      if mine[m.location_id] then W.windmills[#W.windmills + 1] = m end
   end
   W.hour = current_hour(con, W.set) + 1
   W.start_real = now_s()
   W.done = 0
   W.day_rows = nil
   W.zones = nil
   W.stats = {hours = 0, rows = 0, events = 0, purged = 0, purge_time = 0, times = {}, errors = 0}
end

local function writer_event(con)
   local hi = W.hour
   local z, h = floor(hi / 24), hi % 24
   local n = W.set
   local t0 = now_s()
   local trx = not sysbench.opt.skip_trx
   if trx then con:query("BEGIN") end
   if h == 0 or W.zones == nil then
      if h == 0 then daily_changes(con, z) end
      W.day_rows = {}
      W.zones = consumption_of_day(W.customers, z, function(v) W.day_rows[#W.day_rows + 1] = v end)
   end
   -- Production of the hour, one statement; the windmills' current output.
   local values, cases_kw, cases_st, ids = {}, {}, {}, {}
   for _, m in ipairs(W.windmills) do
      local v, kwh, st = production_values(m, z, h)
      if v ~= nil then
         values[#values + 1] = v
         ids[#ids + 1] = m.id
         cases_kw[#cases_kw + 1] = string.format("WHEN %d THEN %d", m.id, floor(kwh))
         cases_st[#cases_st + 1] = string.format("WHEN %d THEN '%s'", m.id, STATUSES[st])
      end
   end
   if #values > 0 then
      con:query("INSERT INTO production" .. n .. " (id, windmill_id, hour, kwh, wind_ms, status) VALUES " ..
                table.concat(values, ","))
      con:query(string.format("UPDATE windmill%d SET kwatts_s = CASE id %s END, status = CASE id %s END WHERE id IN (%s)",
                              n, table.concat(cases_kw, " "), table.concat(cases_st, " "), table.concat(ids, ",")))
   end
   local zone = {}
   zone_values(W.zones, z, h, function(v) zone[#zone + 1] = v end)
   if #zone > 0 then
      con:query("INSERT INTO consumption_zone" .. n .. " (id, region_id, location_id, kind, hour, kwh, customers) VALUES " ..
                table.concat(zone, ","))
   end
   local rows = #values + #zone
   if h == 23 and #W.day_rows > 0 then
      con:query("INSERT INTO consumption_day" .. n ..
                " (id, customer_id, day, kwh, kwh_night, kwh_standard, kwh_peak, peak_kw) VALUES " ..
                table.concat(W.day_rows, ","))
      rows = rows + #W.day_rows
   end
   if trx then con:query("COMMIT") end
   if h == 0 then monthly_purge(con, z) end
   W.stats.hours = W.stats.hours + 1
   W.stats.rows = W.stats.rows + rows
   W.stats.times[#W.stats.times + 1] = now_s() - t0
   W.hour = hi + 1
   W.done = W.done + 1
   -- The simulated clock: an hour every --sim_hour_ms.
   local ms = opt_num("sim_hour_ms")
   if ms > 0 then
      local wait = W.start_real + W.done * ms / 1000 - now_s()
      if wait > 0 then sleep_ms(wait * 1000) end
   end
end

local function writer_done()
   local s = W.stats
   print(string.format("writer %d (set %d): %d simulated hours up to %s, %d rows, %d changes, " ..
                       "write per hour avg %.3f s p95 %.3f s, purged %d rows in %.1f s",
                       sysbench.tid, W.set, s.hours, hour_string(floor(W.hour / 24), W.hour % 24), s.rows,
                       s.events, (#s.times > 0) and (function() local t = 0 for _, x in ipairs(s.times) do t = t + x end return t / #s.times end)() or 0,
                       percentile(s.times, 0.95), s.purged, s.purge_time))
end

-- Live reads (InnoDB) -------------------------------------------------------------

local LIVE = {
   {"L1 windmill last 24 hours", function(n, now)
      return string.format("SELECT hour, kwh, wind_ms, status FROM production%d WHERE windmill_id = %d " ..
                           "AND hour >= '%s' ORDER BY hour", n, rand(1, G.windmills),
                           hour_string(floor((now - 24) / 24), (now - 24) % 24))
   end},
   {"L2 customer month and bill", function(n, now)
      local z = floor(now / 24)
      local di = day_info(z)
      local p = {customer = rand(1, G.customers), from = string.format("%04d-%02d-01", di.y, di.m),
                 to = day_info(z + 1).s}
      return report_sql(REPORT_BY_NAME.cq1, n, p)
   end},
   {"L3 customer open contracts", function(n, now)
      return string.format("SELECT ct.id, ct.producer_id, p.name, ct.share, ct.premium_kwh, ct.valid_from " ..
                           "FROM contract%d ct JOIN producer%d p ON p.id = ct.producer_id " ..
                           "WHERE ct.customer_id = %d AND ct.valid_to > '%s' ORDER BY ct.id",
                           n, n, rand(1, G.customers), day_info(floor(now / 24)).s)
   end},
   {"L4 location windmills not producing", function(n, now)
      return string.format("SELECT id, model, status, kwatts_s FROM windmill%d WHERE location_id = %d " ..
                           "AND status <> 'ok' ORDER BY id", n, rand(1, G.locations))
   end},
   {"L5 producer production today", function(n, now)
      return string.format("SELECT w.id, SUM(pr.kwh) FROM windmill%d w JOIN production%d pr " ..
                           "ON pr.windmill_id = w.id AND pr.hour >= '%s' WHERE w.producer_id = %d " ..
                           "GROUP BY w.id ORDER BY w.id", n, n, day_info(floor(now / 24)).s, rand(1, G.producers))
   end},
}

local L = {}

local function live_init(con)
   if duckdb_on() then con:query("SET SESSION use_secondary_engine = OFF") end
   L.stats = {}
   L.now, L.now_at = nil, 0
end

local function timed(stats, name, con, sql)
   local s = stats[name]
   if s == nil then
      s = {runs = 0, errors = 0, times = {}, offloaded = 0}
      stats[name] = s
   end
   local t0 = now_s()
   local ok, err = pcall(function() con:query(sql) end)
   s.runs = s.runs + 1
   s.times[#s.times + 1] = now_s() - t0
   if not ok then
      s.errors = s.errors + 1
      s.why = "error: " .. error_text(err)
   end
   return s, ok
end

-- The newest hour, read again every 5 seconds.
local function cached_now(con, state, n)
   if state.now == nil or now_s() - state.now_at > 5 then
      state.now = current_hour(con, n)
      state.now_at = now_s()
   end
   return state.now
end

local function live_event(con)
   local n = rand(1, opt_num("tables"))
   local q = LIVE[rand(1, #LIVE)]
   timed(L.stats, q[1], con, q[2](n, cached_now(con, L, n)))
end

local function print_stats(title, stats)
   local names = {}
   for name in pairs(stats) do names[#names + 1] = name end
   table.sort(names)
   local lines = {title}
   for _, name in ipairs(names) do
      local s = stats[name]
      local total = 0
      for _, t in ipairs(s.times) do total = total + t end
      lines[#lines + 1] = string.format("  %-36s runs %5d  in DuckDB %5d  errors %3d  avg %.3f s  p95 %.3f s",
                                        name, s.runs, s.offloaded, s.errors, total / math.max(1, s.runs),
                                        percentile(s.times, 0.95))
      if s.why ~= nil and (s.errors > 0 or s.offloaded < s.runs) then
         lines[#lines + 1] = "      " .. s.why:sub(1, 200)
      end
   end
   print(table.concat(lines, "\n"))
end

-- Requests and reports ----------------------------------------------------------------

local R = {}

-- A random range: short (a week to a month), medium (2 to 12 months) or long
-- (2 to 10 years), inside [lo, hi) days.
local function random_range(lo, hi)
   local x = rand(1, 10)
   local len
   if x <= 3 then len = rand(7, 31) elseif x <= 7 then len = rand(60, 365) else len = rand(730, 3650) end
   len = math.min(len, hi - lo)
   local from = rand(lo, hi - len)
   return from, from + len
end

-- The parameters of a report: the subject and the range from the options,
-- or random ones; a range in the live window under LIVE, anywhere under
-- FULL.
function report_params(r, scope, now_hour, fixed)
   local p = {}
   local today = floor(now_hour / 24) + 1
   local lo = (scope == "FULL") and G.first_day or window_start(today - 1)
   local opt = sysbench.opt
   p.customer = (fixed and opt_num("customer") > 0) and opt_num("customer") or rand(1, G.customers)
   p.producer = (fixed and opt_num("producer") > 0) and opt_num("producer") or rand(1, G.producers)
   p.region = (fixed and opt_num("region") > 0) and opt_num("region") or rand(1, G.regions)
   local from, to = random_range(lo, today)
   if r.month then
      local di = day_info(from)
      from = days_from_civil(di.y, di.m, 1)
      to = days_from_civil(di.m == 12 and di.y + 1 or di.y, di.m == 12 and 1 or di.m + 1, 1)
   end
   p.from = (fixed and opt.from ~= "") and opt.from or day_info(from).s
   p.to = (fixed and opt.to ~= "") and opt.to or day_info(to).s
   return p
end

local function set_scope(con, state, scope)
   if duckdb_on() and state.scope ~= scope then
      con:query("SET SESSION duckdb_history_scope = " .. scope)
      state.scope = scope
   end
end

local function report_session(con)
   con:query("SET SESSION autocommit = 1")
   if not duckdb_on() then return end
   con:query("SET SESSION use_secondary_engine = " .. sysbench.opt.report_mode)
   con:query("SET SESSION duckdb_offload_wait_applied = " ..
             (sysbench.opt.report_wait_applied == "on" and "ON" or "OFF"))
end

-- The scope of one event: FULL needs DuckDB; with report_mode OFF the
-- reports run on InnoDB, over the live window.
local function event_scope()
   local s = sysbench.opt.report_scope
   if not duckdb_on() or sysbench.opt.report_mode == "OFF" then return "LIVE" end
   if s == "MIXED" then return (rand(1, 2) == 1) and "LIVE" or "FULL" end
   return s
end

local function report_init(con)
   report_session(con)
   R.chosen = select_reports(sysbench.opt.reports)
   R.weights, R.total = report_weights(sysbench.opt.report_weights, R.chosen)
   R.stats = {}
   R.lag = {n = 0, sum = 0, max = 0}
end

local function offloads(con)
   return tonumber(status(con, "Secondary_engine_execution_count", "SESSION")) or 0
end

local function report_event(con)
   local x = rand(1, R.total)
   local r
   for _, c in ipairs(R.chosen) do
      x = x - R.weights[c.name]
      if x <= 0 then r = c; break end
   end
   local n = rand(1, opt_num("tables"))
   local scope = event_scope()
   set_scope(con, R, scope)
   local sql = report_sql(r, n, report_params(r, scope, cached_now(con, R, n), false))
   if duckdb_on() then
      local l = tonumber(status(con, "duckdb_apply_lag_seconds")) or 0
      R.lag.n, R.lag.sum = R.lag.n + 1, R.lag.sum + l
      if l > R.lag.max then R.lag.max = l end
   end
   local before = duckdb_on() and offloads(con) or 0
   local s, ok = timed(R.stats, r.name .. " " .. scope, con, sql)
   if ok and duckdb_on() then
      if offloads(con) > before then
         s.offloaded = s.offloaded + 1
      elseif sysbench.opt.report_mode ~= "OFF" then
         -- The server's last refusal, of any session: under ON a query may
         -- also stay on InnoDB below MySQL's cost threshold.
         s.why = "on InnoDB (below the cost threshold, or refused; the server's last refusal, any session: " ..
                 tostring(status(con, "duckdb_offload_last_refusal")) .. ")"
      end
   end
end

-- sysbench hooks ------------------------------------------------------------------------

function thread_init()
   configure()
   check_thread_layout()
   drv = sysbench.sql.driver()
   con = drv:connect()
   CLASS = thread_class()
   if CLASS == "writer" then writer_init(con)
   elseif CLASS == "live" then live_init(con)
   else report_init(con) end
end

function thread_done()
   if CLASS == "writer" then
      writer_done()
   elseif CLASS == "live" then
      print_stats(string.format("live reader %d (InnoDB)", sysbench.tid), L.stats)
   else
      print_stats(string.format("report thread %d (use_secondary_engine = %s, scope %s): applier lag met " ..
                                "avg %.1f s, max %d s", sysbench.tid,
                                duckdb_on() and sysbench.opt.report_mode or "no DuckDB",
                                sysbench.opt.report_scope, R.lag.n > 0 and R.lag.sum / R.lag.n or 0, R.lag.max),
                  R.stats)
   end
   con:disconnect()
end

function event()
   if CLASS == "writer" then writer_event(con)
   elseif CLASS == "live" then live_event(con)
   else report_event(con) end
   if opt_num("reconnect") > 0 then
      EVENTS = (EVENTS or 0) + 1
      if EVENTS % opt_num("reconnect") == 0 then
         con:reconnect()
         if CLASS == "live" then live_init(con) elseif CLASS == "report" then report_session(con); R.scope = nil end
      end
   end
end

function sysbench.hooks.before_restart_event(err)
   pcall(function() con:query("ROLLBACK") end)
   if duckdb_on() then pcall(function() con:query("SET gtid_next = 'AUTOMATIC'") end) end
end

function sysbench.hooks.report_intermediate(stat)
   if sysbench.opt.stats_format == "csv" then sysbench.report_csv(stat)
   elseif sysbench.opt.stats_format == "json" then sysbench.report_json(stat)
   else sysbench.report_default(stat) end
end

function sysbench.hooks.report_cumulative(stat)
   if sysbench.opt.stats_format == "csv" or sysbench.opt.stats_format == "json" then
      sysbench.report_cumulative_csv(stat)
   else
      sysbench.report_cumulative_default(stat)
   end
end

-- report_list / report_once -----------------------------------------------------------

function cmd_report_list()
   configure()
   for _, g in ipairs({"c", "p", "a", "m"}) do
      print(string.format("%s (%s)", GROUP_NAMES[g], g))
      for _, r in ipairs(REPORTS) do
         if r.group == g then
            print(string.format("  %-4s %-8s %s%s", r.name, r.request and "request" or "report",
                                r.question, r.full_only and " [FULL]" or ""))
         end
      end
   end
end

local function result_lines(rs, limit)
   local out = {}
   if rs == nil or rs.nrows == nil then return out, 0 end
   for i = 1, rs.nrows do
      local row = rs:fetch_row()
      if i <= limit then
         local parts = {}
         for j = 1, rs.nfields do parts[j] = row[j] == nil and "NULL" or tostring(row[j]) end
         out[#out + 1] = table.concat(parts, "\t")
      end
   end
   return out, rs.nrows
end

-- Runs the selected reports once each, set 1, with the subject and range of
-- the options (random where not given), and prints where each ran, its time
-- and its first rows.
function cmd_report_once()
   configure()
   local drv = sysbench.sql.driver()
   local con = drv:connect()
   report_session(con)
   local state = {}
   local now = current_hour(con, 1)
   for _, r in ipairs(select_reports(sysbench.opt.reports)) do
      local scope = sysbench.opt.report_scope
      if scope == "MIXED" or not duckdb_on() or sysbench.opt.report_mode == "OFF" then
         scope = event_scope()
         if scope == "FULL" or scope == "LIVE" then
            -- A fixed range older than the live window is history: FULL.
            if duckdb_on() and sysbench.opt.report_mode ~= "OFF" and sysbench.opt.from ~= "" and
               sysbench.opt.from < day_info(window_start(floor(now / 24))).s then
               scope = "FULL"
            end
         end
      end
      set_scope(con, state, scope)
      local p = report_params(r, scope, now, true)
      local sql = report_sql(r, 1, p)
      local params = {}
      if r.subject ~= nil then params[#params + 1] = r.subject .. " " .. p[r.subject] end
      if sql:find(p.from, 1, true) then params[#params + 1] = string.format("[%s, %s)", p.from, p.to) end
      print(string.format("== %s (%s, scope %s%s): %s", r.name, r.request and "request" or "report", scope,
                          #params > 0 and (", " .. table.concat(params, ", ")) or "", r.question))
      if sysbench.opt.print_sql then print(sql .. ";") end
      local before = duckdb_on() and offloads(con) or 0
      local t0 = now_s()
      local ok, rs = pcall(function() return con:query(sql) end)
      local elapsed = now_s() - t0
      if not ok then
         print("   error: " .. error_text(rs))
      else
         -- The rows first: the next statement replaces the result.
         local lines, total = result_lines(rs, opt_num("print_rows"))
         local where = "InnoDB"
         if duckdb_on() and offloads(con) > before then where = "DuckDB" end
         print(string.format("   %d rows, %.3f s, ran in %s", total, elapsed, where))
         if where == "InnoDB" and duckdb_on() and sysbench.opt.report_mode ~= "OFF" then
            print("   last refusal: " .. tostring(status(con, "duckdb_offload_last_refusal")))
         end
         for _, line in ipairs(lines) do print("   " .. line) end
         if total > #lines then print(string.format("   ... %d more", total - #lines)) end
      end
   end
   con:disconnect()
end

-- duckdb_check ----------------------------------------------------------------------

local function rows_of(con, sql)
   local ok, rs = pcall(function() return con:query(sql) end)
   if not ok then return nil, error_text(rs) end
   local out = result_lines(rs, math.huge)
   return out
end

local function wait_applier(con)
   for _ = 1, 600 do
      if status(con, "duckdb_apply_reader_state") == "idle" and
         tonumber(status(con, "duckdb_apply_lag_bytes")) == 0 then
         return
      end
      sleep_ms(1000)
   end
   error("duckdb_check: the binlog applier did not catch up within 600 s")
end

-- With the writers stopped: every selected report in LIVE scope on InnoDB
-- and in DuckDB (FORCED), results compared line by line; requests with
-- fixed subjects (id 1 or the options) over the live window. Then the rows:
-- InnoDB against DuckDB's live rows, and DuckDB's archived rows against the
-- rows the tagged purges deleted.
function cmd_duckdb_check()
   configure()
   local drv = sysbench.sql.driver()
   local con = drv:connect()
   wait_applier(con)
   con:query("SET SESSION duckdb_history_scope = LIVE")
   local now = current_hour(con, 1)
   local result = {identical = 0, different = 0, refused = 0}
   for n = 1, opt_num("tables") do
      for _, r in ipairs(select_reports(sysbench.opt.duckdb_check_reports)) do
         local p = {customer = opt_num("customer") > 0 and opt_num("customer") or 1,
                    producer = opt_num("producer") > 0 and opt_num("producer") or 1,
                    region = opt_num("region") > 0 and opt_num("region") or 1,
                    from = day_info(window_start(floor(now / 24))).s, to = day_info(floor(now / 24) + 1).s}
         if r.month then
            local di = day_info(window_start(floor(now / 24)))
            p.to = day_info(days_from_civil(di.m == 12 and di.y + 1 or di.y, di.m == 12 and 1 or di.m + 1, 1)).s
         end
         local sql = report_sql(r, n, p)
         local name = r.name .. " set " .. n
         con:query("SET SESSION use_secondary_engine = OFF")
         local t0 = now_s()
         local innodb, err = rows_of(con, sql)
         local t_innodb = now_s() - t0
         if innodb == nil then
            print(string.format("ERROR     %s: InnoDB: %s", name, err))
            result.different = result.different + 1
         else
            con:query("SET SESSION use_secondary_engine = FORCED")
            t0 = now_s()
            local duck
            duck, err = rows_of(con, sql)
            local t_duck = now_s() - t0
            con:query("SET SESSION use_secondary_engine = OFF")
            if duck == nil then
               print(string.format("REFUSED   %s: %s", name, err))
               result.refused = result.refused + 1
            else
               local same, why = (#innodb == #duck), string.format("%d rows against %d", #innodb, #duck)
               if same then
                  for i = 1, #innodb do
                     if innodb[i] ~= duck[i] then
                        same, why = false, "line " .. i .. ": InnoDB " .. innodb[i] .. " | DuckDB " .. duck[i]
                        break
                     end
                  end
               end
               if same then
                  print(string.format("IDENTICAL %s (%d rows; InnoDB %.3f s, DuckDB %.3f s)", name, #innodb,
                                      t_innodb, t_duck))
                  result.identical = result.identical + 1
               else
                  print(string.format("DIFFERENT %s: %s", name, why))
                  result.different = result.different + 1
               end
            end
         end
      end
      for _, base in ipairs(ALL_TABLES) do
         local t = base .. n
         con:query("SET SESSION use_secondary_engine = OFF")
         local innodb = tonumber(con:query_row("SELECT COUNT(*) FROM " .. t))
         con:query("SET SESSION use_secondary_engine = FORCED")
         local live = tonumber(con:query_row("SELECT COUNT(*) FROM " .. t))
         local line = string.format("%-20s InnoDB %d, DuckDB live %d", t, innodb, live)
         local ok = innodb == live
         if HISTORY[base] then
            con:query("SET SESSION duckdb_history_scope = FULL")
            local full = tonumber(con:query_row("SELECT COUNT(*) FROM " .. t))
            con:query("SET SESSION duckdb_history_scope = LIVE")
            con:query("SET SESSION use_secondary_engine = OFF")
            local purged = tonumber(con:query_row(
               "SELECT COALESCE(SUM(rows_deleted), 0) FROM htap_purge_log WHERE tagged = 1 AND tbl = '" .. t .. "'"))
            line = line .. string.format(", archived %d, purged with the tag %d", full - live, purged)
            ok = ok and (full - live == purged)
         end
         con:query("SET SESSION use_secondary_engine = OFF")
         print((ok and "ROWS OK   " or "ROWS DIFF ") .. line)
         if not ok then result.different = result.different + 1 end
      end
   end
   print(string.format("duckdb_check: %d identical, %d different, %d refused",
                       result.identical, result.different, result.refused))
   con:disconnect()
end
