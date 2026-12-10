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
-- windmills_htap: the requests (one subject over a range) and the reports
-- (the whole population). Each has a name, a group (c customers, p
-- producers, a areas, m market), the question it answers and its SQL.
--
-- Placeholders: {t} the set number, {customer}, {producer}, {region}, {from},
-- {to} (a day range, to exclusive). Macros: SEASON(x) and BAND(x) give the
-- season and the hour band of a date or hour, as the tariff stores them.
-- Every statement has a full ORDER BY, so that InnoDB and DuckDB results
-- compare line by line.
-- -----------------------------------------------------------------------------

local SEASON = "(CASE WHEN MONTH(%s) IN (12, 1, 2) THEN 'winter' WHEN MONTH(%s) IN (3, 4, 5) THEN 'spring' " ..
               "WHEN MONTH(%s) IN (6, 7, 8) THEN 'summer' ELSE 'autumn' END)"
local BAND = "(CASE WHEN HOUR(%s) < 7 THEN 'night' WHEN HOUR(%s) BETWEEN 17 AND 20 THEN 'peak' ELSE 'standard' END)"

-- The kWh of a day in the tariff row's band.
local BAND_KWH = "(CASE tf.band WHEN 'night' THEN cd.kwh_night WHEN 'peak' THEN cd.kwh_peak ELSE cd.kwh_standard END)"

-- A customer's days with the tariff valid on each (three rows a day, one per
-- band).
local DAY_TARIFF = [[
JOIN customer{t} cu ON cu.id = cd.customer_id
JOIN location{t} l ON l.id = cu.location_id
JOIN tariff{t} tf ON tf.region_id = l.region_id AND tf.kind = cu.kind
 AND tf.season = SEASON(cd.day) AND tf.valid_from <= cd.day AND cd.day < tf.valid_to]]

-- A windmill's hours with the feed-in price (the industry tariff of its
-- region, in the hour's band).
local HOUR_TARIFF = [[
JOIN windmill{t} w ON w.id = pr.windmill_id
JOIN location{t} l ON l.id = w.location_id
JOIN tariff{t} tf ON tf.region_id = l.region_id AND tf.kind = 'industry'
 AND tf.season = SEASON(pr.hour) AND tf.band = BAND(pr.hour)
 AND tf.valid_from <= pr.hour AND pr.hour < tf.valid_to]]

local CD_RANGE = "cd.day >= '{from}' AND cd.day < '{to}'"
local PR_RANGE = "pr.hour >= '{from}' AND pr.hour < '{to}'"

REPORTS = {
   -- Customers ------------------------------------------------------------
   {name = "cq1", group = "c", subject = "customer",
    question = "customer X: kWh and amount paid per month in [from, to) (energy at the tariff of the day, plus the contract premiums)",
    sql = [[
WITH e AS (
 SELECT cd.day, SUM(BAND_KWH * tf.price_kwh) AS energy
 FROM consumption_day{t} cd DAY_TARIFF
 WHERE cd.customer_id = {customer} AND CD_RANGE
 GROUP BY cd.day),
p AS (
 SELECT cd.day, SUM(cd.kwh * ct.share * ct.premium_kwh) AS premium
 FROM consumption_day{t} cd
 JOIN contract{t} ct ON ct.customer_id = cd.customer_id AND ct.valid_from <= cd.day AND cd.day < ct.valid_to
 WHERE cd.customer_id = {customer} AND CD_RANGE
 GROUP BY cd.day)
SELECT YEAR(cd.day) AS y, MONTH(cd.day) AS m, SUM(cd.kwh) AS kwh,
 ROUND(SUM(e.energy), 2) AS energy, ROUND(SUM(COALESCE(p.premium, 0)), 2) AS premium,
 ROUND(SUM(e.energy) + SUM(COALESCE(p.premium, 0)), 2) AS amount
FROM consumption_day{t} cd
JOIN e ON e.day = cd.day
LEFT JOIN p ON p.day = cd.day
WHERE cd.customer_id = {customer} AND CD_RANGE
GROUP BY YEAR(cd.day), MONTH(cd.day)
ORDER BY y, m]]},

   {name = "cq2", group = "c", subject = "customer", month = true,
    question = "customer X: the bill of one month, by producer (contract share) and band, with subtotals",
    sql = [[
SELECT ct.producer_id, tf.band,
 SUM(BAND_KWH * ct.share) AS kwh,
 ROUND(SUM(BAND_KWH * ct.share * (tf.price_kwh + ct.premium_kwh)), 2) AS amount
FROM consumption_day{t} cd DAY_TARIFF
JOIN contract{t} ct ON ct.customer_id = cd.customer_id AND ct.valid_from <= cd.day AND cd.day < ct.valid_to
WHERE cd.customer_id = {customer} AND CD_RANGE
GROUP BY ct.producer_id, tf.band WITH ROLLUP
ORDER BY ct.producer_id, tf.band]]},

   {name = "cq3", group = "c", subject = "customer",
    question = "customer X: each year against the year before and against the average of its kind in its region",
    sql = [[
WITH me AS (
 SELECT cu.kind, l.region_id FROM customer{t} cu JOIN location{t} l ON l.id = cu.location_id
 WHERE cu.id = {customer}),
y AS (
 SELECT cd.customer_id, YEAR(cd.day) AS yr, SUM(cd.kwh) AS kwh
 FROM consumption_day{t} cd
 JOIN customer{t} cu ON cu.id = cd.customer_id
 JOIN location{t} l ON l.id = cu.location_id
 JOIN me ON me.kind = cu.kind AND me.region_id = l.region_id
 WHERE CD_RANGE
 GROUP BY cd.customer_id, YEAR(cd.day)),
z AS (
 SELECT customer_id, yr, kwh, AVG(kwh) OVER (PARTITION BY yr) AS peers, COUNT(*) OVER (PARTITION BY yr) AS n
 FROM y)
SELECT yr, kwh, LAG(kwh) OVER (ORDER BY yr) AS previous, ROUND(peers, 3) AS peers_avg, n AS peers
FROM z WHERE customer_id = {customer}
ORDER BY yr]]},

   {name = "c1", group = "c",
    question = "top 10 customers per region and year by consumption",
    sql = [[
SELECT region_id, yr, rk, customer_id, kwh FROM (
 SELECT l.region_id, YEAR(cd.day) AS yr, cd.customer_id, SUM(cd.kwh) AS kwh,
  RANK() OVER (PARTITION BY l.region_id, YEAR(cd.day) ORDER BY SUM(cd.kwh) DESC) AS rk
 FROM consumption_day{t} cd
 JOIN customer{t} cu ON cu.id = cd.customer_id
 JOIN location{t} l ON l.id = cu.location_id
 GROUP BY l.region_id, YEAR(cd.day), cd.customer_id) z
WHERE rk <= 10
ORDER BY region_id, yr, rk, customer_id]]},

   {name = "c2", group = "c",
    question = "quartiles of daily kWh per kind and year",
    sql = [[
SELECT cu.kind, z.yr, z.q, COUNT(*) AS days, MIN(z.kwh) AS min_kwh, MAX(z.kwh) AS max_kwh, AVG(z.kwh) AS avg_kwh
FROM (
 SELECT cd.customer_id, YEAR(cd.day) AS yr, cd.kwh,
  NTILE(4) OVER (PARTITION BY cu.kind, YEAR(cd.day) ORDER BY cd.kwh, cd.id) AS q
 FROM consumption_day{t} cd JOIN customer{t} cu ON cu.id = cd.customer_id) z
JOIN customer{t} cu ON cu.id = z.customer_id
GROUP BY cu.kind, z.yr, z.q
ORDER BY cu.kind, z.yr, z.q]]},

   {name = "c3", group = "c",
    question = "average price paid per kWh by kind, region and year",
    sql = [[
SELECT cu.kind, l.region_id, YEAR(cd.day) AS yr, SUM(BAND_KWH) AS kwh,
 ROUND(SUM(BAND_KWH * tf.price_kwh) / SUM(BAND_KWH), 5) AS price_kwh
FROM consumption_day{t} cd DAY_TARIFF
GROUP BY cu.kind, l.region_id, YEAR(cd.day)
ORDER BY cu.kind, l.region_id, yr]]},

   -- Producers --------------------------------------------------------------
   {name = "pq1", group = "p", subject = "producer",
    question = "producer X: kWh produced and feed-in revenue per windmill in [from, to)",
    sql = [[
SELECT w.id, w.model, SUM(pr.kwh) AS kwh, ROUND(SUM(pr.kwh * tf.price_kwh), 2) AS revenue
FROM production{t} pr HOUR_TARIFF
WHERE w.producer_id = {producer} AND PR_RANGE
GROUP BY w.id, w.model
ORDER BY w.id]]},

   {name = "pq2", group = "p", subject = "producer",
    question = "producer X: missed production in [from, to) by cause, and the revenue it lost",
    sql = [[
SELECT w.id, w.model, COUNT(*) AS hours, SUM(pr.kwh) AS produced,
 SUM(w.capacity_kw - pr.kwh) AS missed,
 SUM(CASE WHEN pr.status = 'maintenance' THEN w.capacity_kw ELSE 0 END) AS maintenance,
 SUM(CASE WHEN pr.status = 'stopped' AND pr.wind_ms >= 25 THEN w.capacity_kw ELSE 0 END) AS storm,
 SUM(CASE WHEN pr.status = 'stopped' AND pr.wind_ms < 25 THEN w.capacity_kw ELSE 0 END) AS failure,
 SUM(CASE WHEN pr.status = 'reduced' THEN w.capacity_kw - pr.kwh ELSE 0 END) AS curtailed,
 SUM(CASE WHEN pr.status = 'ok' THEN w.capacity_kw - pr.kwh ELSE 0 END) AS low_wind,
 ROUND(SUM(CASE WHEN pr.status <> 'ok' THEN (w.capacity_kw - pr.kwh) * tf.price_kwh ELSE 0 END), 2) AS lost_revenue
FROM production{t} pr HOUR_TARIFF
WHERE w.producer_id = {producer} AND PR_RANGE
GROUP BY w.id, w.model
ORDER BY w.id]]},

   {name = "p1", group = "p",
    question = "feed-in revenue per producer and year",
    sql = [[
SELECT w.producer_id, YEAR(pr.hour) AS yr, SUM(pr.kwh) AS kwh, ROUND(SUM(pr.kwh * tf.price_kwh), 2) AS revenue
FROM production{t} pr HOUR_TARIFF
GROUP BY w.producer_id, YEAR(pr.hour)
ORDER BY w.producer_id, yr]]},

   {name = "p2", group = "p",
    question = "availability per model and age: share of hours by status",
    sql = [[
SELECT w.model, YEAR(pr.hour) - YEAR(w.installed) AS age, COUNT(*) AS hours,
 ROUND(SUM(CASE WHEN pr.status = 'ok' THEN 1 ELSE 0 END) / COUNT(*), 4) AS ok,
 ROUND(SUM(CASE WHEN pr.status = 'reduced' THEN 1 ELSE 0 END) / COUNT(*), 4) AS reduced,
 ROUND(SUM(CASE WHEN pr.status = 'stopped' THEN 1 ELSE 0 END) / COUNT(*), 4) AS stopped,
 ROUND(SUM(CASE WHEN pr.status = 'maintenance' THEN 1 ELSE 0 END) / COUNT(*), 4) AS maintenance
FROM production{t} pr JOIN windmill{t} w ON w.id = pr.windmill_id
GROUP BY w.model, YEAR(pr.hour) - YEAR(w.installed)
ORDER BY w.model, age]]},

   {name = "p3", group = "p",
    question = "windmills that produced over 20% less than the year before",
    sql = [[
WITH y AS (
 SELECT windmill_id, YEAR(hour) AS yr, SUM(kwh) AS kwh FROM production{t}
 GROUP BY windmill_id, YEAR(hour)),
z AS (
 SELECT windmill_id, yr, kwh, LAG(kwh) OVER (PARTITION BY windmill_id ORDER BY yr) AS previous FROM y)
SELECT windmill_id, yr, kwh, previous, ROUND(100 * (kwh - previous) / previous, 2) AS change_pct
FROM z WHERE previous > 0 AND kwh < previous * 0.8
ORDER BY yr, windmill_id]]},

   {name = "p4", group = "p",
    question = "market share of each producer per region and year, and its change",
    sql = [[
WITH y AS (
 SELECT l.region_id, YEAR(pr.hour) AS yr, w.producer_id, SUM(pr.kwh) AS kwh
 FROM production{t} pr
 JOIN windmill{t} w ON w.id = pr.windmill_id
 JOIN location{t} l ON l.id = w.location_id
 GROUP BY l.region_id, YEAR(pr.hour), w.producer_id),
s AS (
 SELECT region_id, yr, producer_id, kwh, ROUND(kwh / SUM(kwh) OVER (PARTITION BY region_id, yr), 4) AS share FROM y)
SELECT region_id, yr, producer_id, kwh, share,
 share - LAG(share) OVER (PARTITION BY region_id, producer_id ORDER BY yr) AS change_share
FROM s
ORDER BY region_id, yr, producer_id]]},

   {name = "p5", group = "p", full_only = true,
    question = "lifetime totals per producer (FULL scope: the history only DuckDB has)",
    sql = [[
SELECT p.id, p.name, MIN(pr.hour) AS first_hour, MAX(pr.hour) AS last_hour,
 COUNT(DISTINCT pr.windmill_id) AS windmills, SUM(pr.kwh) AS kwh
FROM production{t} pr
JOIN windmill{t} w ON w.id = pr.windmill_id
JOIN producer{t} p ON p.id = w.producer_id
GROUP BY p.id, p.name
ORDER BY kwh DESC, p.id]]},

   -- Areas -----------------------------------------------------------------
   {name = "aq1", group = "a", subject = "region",
    question = "region X: consumption and production per day in [from, to)",
    sql = [[
WITH c AS (
 SELECT DATE(z.hour) AS d, SUM(z.kwh) AS kwh FROM consumption_zone{t} z
 WHERE z.region_id = {region} AND z.hour >= '{from}' AND z.hour < '{to}'
 GROUP BY DATE(z.hour)),
p AS (
 SELECT DATE(pr.hour) AS d, SUM(pr.kwh) AS kwh
 FROM production{t} pr
 JOIN windmill{t} w ON w.id = pr.windmill_id
 JOIN location{t} l ON l.id = w.location_id
 WHERE l.region_id = {region} AND PR_RANGE
 GROUP BY DATE(pr.hour))
SELECT c.d, c.kwh AS consumed, COALESCE(p.kwh, 0) AS produced, COALESCE(p.kwh, 0) - c.kwh AS balance
FROM c LEFT JOIN p ON p.d = c.d
ORDER BY c.d]]},

   {name = "a1", group = "a",
    question = "load profile: average consumption per climate, kind, season and hour of day",
    sql = [[
SELECT r.climate, z.kind, SEASON(z.hour) AS season, HOUR(z.hour) AS h, ROUND(AVG(z.kwh), 3) AS avg_kwh
FROM consumption_zone{t} z JOIN region{t} r ON r.id = z.region_id
GROUP BY r.climate, z.kind, SEASON(z.hour), HOUR(z.hour)
ORDER BY r.climate, z.kind, season, h]]},

   {name = "a2", group = "a",
    question = "the 10 peak hours per region and year, with season and climate",
    sql = [[
SELECT t.region_id, r.name, r.climate, t.yr, t.rn, t.hour, SEASON(t.hour) AS season, t.kwh
FROM (
 SELECT z.region_id, YEAR(z.hour) AS yr, z.hour, SUM(z.kwh) AS kwh,
  ROW_NUMBER() OVER (PARTITION BY z.region_id, YEAR(z.hour) ORDER BY SUM(z.kwh) DESC, z.hour) AS rn
 FROM consumption_zone{t} z
 GROUP BY z.region_id, YEAR(z.hour), z.hour) t
JOIN region{t} r ON r.id = t.region_id
WHERE t.rn <= 10
ORDER BY t.region_id, t.yr, t.rn]]},

   {name = "a3", group = "a",
    question = "supply balance per region and month: hours where production did not cover consumption",
    sql = [[
WITH c AS (
 SELECT region_id, hour, SUM(kwh) AS kwh FROM consumption_zone{t} GROUP BY region_id, hour),
p AS (
 SELECT l.region_id, pr.hour, SUM(pr.kwh) AS kwh
 FROM production{t} pr
 JOIN windmill{t} w ON w.id = pr.windmill_id
 JOIN location{t} l ON l.id = w.location_id
 GROUP BY l.region_id, pr.hour)
SELECT c.region_id, YEAR(c.hour) AS yr, MONTH(c.hour) AS m, COUNT(*) AS hours,
 SUM(CASE WHEN COALESCE(p.kwh, 0) < c.kwh THEN 1 ELSE 0 END) AS deficit_hours,
 SUM(c.kwh) AS consumed, SUM(COALESCE(p.kwh, 0)) AS produced
FROM c LEFT JOIN p ON p.region_id = c.region_id AND p.hour = c.hour
GROUP BY c.region_id, YEAR(c.hour), MONTH(c.hour)
ORDER BY c.region_id, yr, m]]},

   {name = "a4", group = "a",
    question = "consumption per region, location and kind, with subtotals",
    sql = [[
SELECT l.region_id, cu.location_id, cu.kind, SUM(cd.kwh) AS kwh, COUNT(DISTINCT cd.customer_id) AS customers
FROM consumption_day{t} cd
JOIN customer{t} cu ON cu.id = cd.customer_id
JOIN location{t} l ON l.id = cu.location_id
GROUP BY l.region_id, cu.location_id, cu.kind WITH ROLLUP
ORDER BY l.region_id, cu.location_id, cu.kind]]},

   {name = "a5", group = "a",
    question = "30-day moving average of daily production per location: its monthly low and high",
    sql = [[
WITH d AS (
 SELECT w.location_id, DATE(pr.hour) AS dy, SUM(pr.kwh) AS kwh
 FROM production{t} pr JOIN windmill{t} w ON w.id = pr.windmill_id
 GROUP BY w.location_id, DATE(pr.hour)),
m AS (
 SELECT location_id, dy,
  AVG(kwh) OVER (PARTITION BY location_id ORDER BY dy RANGE BETWEEN INTERVAL 29 DAY PRECEDING AND CURRENT ROW) AS ma
 FROM d)
SELECT location_id, YEAR(dy) AS yr, MONTH(dy) AS mo, ROUND(MIN(ma), 3) AS low, ROUND(MAX(ma), 3) AS high
FROM m
GROUP BY location_id, YEAR(dy), MONTH(dy)
ORDER BY location_id, yr, mo]]},

   {name = "a6", group = "a",
    question = "weather: production per wind speed band and season, and the storm stops",
    sql = [[
SELECT SEASON(pr.hour) AS season,
 CASE WHEN pr.wind_ms < 3 THEN '00-03' WHEN pr.wind_ms < 6 THEN '03-06' WHEN pr.wind_ms < 9 THEN '06-09'
  WHEN pr.wind_ms < 12 THEN '09-12' WHEN pr.wind_ms < 25 THEN '12-25' ELSE '25+' END AS wind,
 COUNT(*) AS hours, ROUND(SUM(pr.kwh) / SUM(w.capacity_kw), 4) AS load_factor,
 SUM(CASE WHEN pr.status = 'stopped' THEN 1 ELSE 0 END) AS stopped
FROM production{t} pr JOIN windmill{t} w ON w.id = pr.windmill_id
GROUP BY SEASON(pr.hour), wind
ORDER BY season, wind]]},

   {name = "a7", group = "a",
    question = "consumption of the locations whose name starts with 'Mál' (accents and case ignored)",
    sql = [[
SELECT l.id, l.name, cu.kind, SUM(cd.kwh) AS kwh
FROM consumption_day{t} cd
JOIN customer{t} cu ON cu.id = cd.customer_id
JOIN location{t} l ON l.id = cu.location_id
WHERE l.name LIKE 'Mál%'
GROUP BY l.id, l.name, cu.kind
ORDER BY l.id, cu.kind]]},

   {name = "a8", group = "a",
    question = "heating and cooling: summer and winter consumption against spring and autumn, per region and year",
    sql = [[
WITH s AS (
 SELECT z.region_id, YEAR(z.hour) AS yr,
  SUM(CASE WHEN MONTH(z.hour) IN (6, 7, 8) THEN z.kwh ELSE 0 END) AS summer,
  SUM(CASE WHEN MONTH(z.hour) IN (12, 1, 2) THEN z.kwh ELSE 0 END) AS winter,
  SUM(CASE WHEN MONTH(z.hour) IN (3, 4, 5, 9, 10, 11) THEN z.kwh ELSE 0 END) / 2 AS mild
 FROM consumption_zone{t} z
 GROUP BY z.region_id, YEAR(z.hour))
SELECT s.region_id, r.climate, s.yr, ROUND(s.summer / s.mild, 3) AS cooling, ROUND(s.winter / s.mild, 3) AS heating,
 ROUND(s.summer / s.mild, 3) - LAG(ROUND(s.summer / s.mild, 3)) OVER (PARTITION BY s.region_id ORDER BY s.yr) AS cooling_change
FROM s JOIN region{t} r ON r.id = s.region_id
WHERE s.mild > 0
ORDER BY s.region_id, s.yr]]},

   -- Market ----------------------------------------------------------------
   {name = "m1", group = "m",
    question = "customers who changed supplier, with their suppliers' names in order",
    sql = [[
SELECT ct.customer_id, COUNT(DISTINCT ct.valid_from) AS periods, COUNT(DISTINCT ct.producer_id) AS producers,
 GROUP_CONCAT(DISTINCT p.name ORDER BY p.name SEPARATOR ', ') AS names
FROM contract{t} ct JOIN producer{t} p ON p.id = ct.producer_id
GROUP BY ct.customer_id
HAVING COUNT(DISTINCT ct.valid_from) > 1
ORDER BY producers DESC, ct.customer_id
LIMIT 100]]},

   {name = "m2", group = "m",
    question = "customers started and stopped per year and region, with subtotals",
    sql = [[
SELECT yr, region_id, SUM(started) AS started, SUM(stopped) AS stopped
FROM (
 SELECT YEAR(cu.since) AS yr, l.region_id, 1 AS started, 0 AS stopped
 FROM customer{t} cu JOIN location{t} l ON l.id = cu.location_id
 UNION ALL
 SELECT YEAR(cu.until), l.region_id, 0, 1
 FROM customer{t} cu JOIN location{t} l ON l.id = cu.location_id WHERE cu.until IS NOT NULL) e
GROUP BY yr, region_id WITH ROLLUP]]},

   {name = "m3", group = "m", subject = "region",
    question = "region X: every price change of its tariff, with the previous price and the change in percent",
    sql = [[
SELECT kind, season, band, valid_from, price_kwh,
 LAG(price_kwh) OVER (PARTITION BY kind, season, band ORDER BY valid_from) AS previous,
 ROUND(100 * (price_kwh - LAG(price_kwh) OVER (PARTITION BY kind, season, band ORDER BY valid_from)) /
  LAG(price_kwh) OVER (PARTITION BY kind, season, band ORDER BY valid_from), 2) AS change_pct
FROM tariff{t}
WHERE region_id = {region}
ORDER BY kind, season, band, valid_from]]},
}

REPORT_BY_NAME = {}
for _, r in ipairs(REPORTS) do
   r.request = r.subject ~= nil
   REPORT_BY_NAME[r.name] = r
end

GROUP_NAMES = {c = "customers", p = "producers", a = "areas", m = "market"}

-- The statement of a report for set t and parameters p.
function report_sql(r, t, p)
   local s = r.sql:gsub("DAY_TARIFF", DAY_TARIFF):gsub("HOUR_TARIFF", HOUR_TARIFF)
                  :gsub("BAND_KWH", BAND_KWH):gsub("CD_RANGE", CD_RANGE):gsub("PR_RANGE", PR_RANGE)
   s = s:gsub("SEASON%(([%w%.]+)%)", function(x) return string.format(SEASON, x, x, x) end)
   s = s:gsub("BAND%(([%w%.]+)%)", function(x) return string.format(BAND, x, x) end)
   s = s:gsub("{(%w+)}", function(k)
      if k == "t" then return tostring(t) end
      local v = p[k]
      if v == nil then error("report " .. r.name .. ": no value for {" .. k .. "}") end
      return tostring(v)
   end)
   return s
end

-- The reports named by a selection: all, names, groups, requests, reports
-- (comma separated, mixed).
function select_reports(spec)
   local chosen, seen = {}, {}
   local function add(r)
      if not seen[r.name] then seen[r.name] = true; chosen[#chosen + 1] = r end
   end
   for tok in string.gmatch(spec or "all", "[^,%s]+") do
      if tok == "all" then
         for _, r in ipairs(REPORTS) do add(r) end
      elseif tok == "requests" or tok == "reports" then
         for _, r in ipairs(REPORTS) do
            if r.request == (tok == "requests") then add(r) end
         end
      elseif GROUP_NAMES[tok] ~= nil then
         for _, r in ipairs(REPORTS) do if r.group == tok then add(r) end end
      elseif REPORT_BY_NAME[tok] ~= nil then
         add(REPORT_BY_NAME[tok])
      else
         error("--reports: unknown name or group '" .. tok .. "' (report_list lists them)")
      end
   end
   if #chosen == 0 then error("--reports selects nothing") end
   return chosen
end

-- name:weight pairs.
function report_weights(spec, chosen)
   local w = {}
   for _, r in ipairs(chosen) do w[r.name] = 1 end
   for name, v in string.gmatch(spec or "", "([%w]+):(%d+)") do
      if w[name] == nil then error("--report_weights: '" .. name .. "' is not among --reports") end
      w[name] = tonumber(v)
   end
   local total = 0
   for _, r in ipairs(chosen) do total = total + w[r.name] end
   return w, total
end
