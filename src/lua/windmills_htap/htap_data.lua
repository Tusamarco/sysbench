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
-- windmills_htap: the data generator.
--
-- Everything is a function of --seed and of the entity's id, the day and the
-- hour: prepare (any number of threads, any order) and the writers of a run
-- produce the same rows for the same hour. No sysbench.rand here: its
-- sequence depends on the thread.
--
-- Days are counted from 1970-01-01 (day 0), hours from day 0 hour 0; dates
-- are UTC, without time zones.
-- -----------------------------------------------------------------------------

local bit = require("bit")
local bxor, rshift = bit.bxor, bit.rshift
local floor = math.floor

local U32 = 4294967296

-- Unsigned 32-bit multiplication, exact with doubles.
local function mul32(a, b)
   local alo = a % 65536
   local ahi = (a - alo) / 65536
   local blo = b % 65536
   local bhi = (b - blo) / 65536
   return ((alo * bhi + ahi * blo) % 65536 * 65536 + alo * blo) % U32
end

-- murmur3's finalizer.
local function fmix(h)
   h = bxor(h, rshift(h, 16)) % U32
   h = mul32(h, 0x85ebca6b)
   h = bxor(h, rshift(h, 13)) % U32
   h = mul32(h, 0xc2b2ae35)
   return bxor(h, rshift(h, 16)) % U32
end

local SEED = 1

function htap_set_seed(seed)
   SEED = fmix((tonumber(seed) or 1) % U32)
end

-- A number in [0, 1) from up to four integers; the first one is a salt
-- naming what is drawn, so that draws of different things do not correlate.
function rnd(a, b, c, d)
   local h = fmix((SEED + a * 40503) % U32)
   h = fmix((h + (b or 0)) % U32)
   if c ~= nil then h = fmix((h + c) % U32) end
   if d ~= nil then h = fmix((h + d) % U32) end
   return h / U32
end

-- An integer in [lo, hi].
function rnd_int(lo, hi, a, b, c, d)
   return lo + floor(rnd(a, b, c, d) * (hi - lo + 1))
end

-- Salts.
local S_LOC, S_PROD, S_MILL, S_CUST, S_TARIFF, S_CONTRACT, S_WIND, S_STORM,
      S_MAINT, S_FAIL, S_REDUCED, S_CDAY, S_PEAK, S_NAME, S_UUID, S_WRITER =
      1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16
HTAP_SALT_WRITER = S_WRITER

-- Calendar ---------------------------------------------------------------------

function days_from_civil(y, m, d)
   if m <= 2 then y = y - 1 end
   local era = floor(y / 400)
   local yoe = y - era * 400
   local mp = (m + 9) % 12
   local doy = floor((153 * mp + 2) / 5) + d - 1
   local doe = yoe * 365 + floor(yoe / 4) - floor(yoe / 100) + doy
   return era * 146097 + doe - 719468
end

local function civil_from_days(z)
   z = z + 719468
   local era = floor(z / 146097)
   local doe = z - era * 146097
   local yoe = floor((doe - floor(doe / 1460) + floor(doe / 36524) -
                      floor(doe / 146096)) / 365)
   local y = yoe + era * 400
   local doy = doe - (365 * yoe + floor(yoe / 4) - floor(yoe / 100))
   local mp = floor((5 * doy + 2) / 153)
   local d = doy - floor((153 * mp + 2) / 5) + 1
   local m = mp < 10 and mp + 3 or mp - 9
   if m <= 2 then y = y + 1 end
   return y, m, d
end

SEASONS = {"winter", "spring", "summer", "autumn"}
local SEASON_OF_MONTH = {1, 1, 2, 2, 2, 3, 3, 3, 4, 4, 4, 1}
BANDS = {"night", "standard", "peak"}
-- The fixed hour bands (local time of the region): night 00-07, peak 17-21.
BAND_OF_HOUR = {}
for h = 0, 23 do
   BAND_OF_HOUR[h] = (h < 7) and 1 or ((h >= 17 and h <= 20) and 3 or 2)
end
local HOUR_SUFFIX = {}
for h = 0, 23 do HOUR_SUFFIX[h] = string.format(" %02d:00:00", h) end

local day_cache = {}

-- A day: s (YYYY-MM-DD), y, m, d, wd (0 = Sunday), season (1..4), weekend.
function day_info(z)
   local i = day_cache[z]
   if i == nil then
      local y, m, d = civil_from_days(z)
      local wd = (z + 4) % 7
      i = {s = string.format("%04d-%02d-%02d", y, m, d), y = y, m = m, d = d,
           wd = wd, season = SEASON_OF_MONTH[m], weekend = (wd == 0 or wd == 6)}
      day_cache[z] = i
   end
   return i
end

function hour_string(z, h)
   return day_info(z).s .. HOUR_SUFFIX[h]
end

-- Ids of the facts: time-ordered overall (DuckDB's zone maps, DWL-24), and a
-- day or an hour is a primary key range (the purge deletes by range).
function production_id(hour_index, windmill_id) return hour_index * 1000000 + windmill_id end
function consumption_day_id(z, customer_id) return z * 10000000 + customer_id end
function consumption_zone_id(hour_index, place_id, kind) return hour_index * 1000000 + place_id * 10 + kind end

-- Dimensions -------------------------------------------------------------------

REGIONS = {
   {"Andalucía", "Europe", "Europe/Madrid", "hot"},
   {"Bretagne", "Europe", "Europe/Paris", "temperate"},
   {"Norrland", "Europe", "Europe/Stockholm", "cold"},
   {"Texas", "North America", "America/Chicago", "hot"},
   {"Québec", "North America", "America/Toronto", "cold"},
   {"Schleswig-Holstein", "Europe", "Europe/Berlin", "temperate"},
   {"Sicilia", "Europe", "Europe/Rome", "hot"},
   {"Patagonia", "South America", "America/Argentina/Buenos_Aires", "cold"},
   {"Jylland", "Europe", "Europe/Copenhagen", "temperate"},
   {"Gujarat", "Asia", "Asia/Kolkata", "hot"},
   {"Hokkaidō", "Asia", "Asia/Tokyo", "cold"},
   {"Iowa", "North America", "America/Chicago", "temperate"},
   {"Ceará", "South America", "America/Fortaleza", "hot"},
   {"Gansu", "Asia", "Asia/Shanghai", "cold"},
   {"Western Cape", "Africa", "Africa/Johannesburg", "temperate"},
   {"South Australia", "Oceania", "Australia/Adelaide", "hot"},
   {"Rogaland", "Europe", "Europe/Oslo", "cold"},
   {"Canterbury", "Oceania", "Pacific/Auckland", "temperate"},
   {"Puglia", "Europe", "Europe/Rome", "hot"},
   {"Galicia", "Europe", "Europe/Madrid", "temperate"},
}
CLIMATES = {hot = 1, temperate = 2, cold = 3}
KINDS = {"residential", "business", "industry", "public"}
PRODUCER_KINDS = {"cooperative", "utility", "private", "municipal"}
STATUSES = {"ok", "reduced", "stopped", "maintenance"}

-- model, capacity_kw, hub_height_m, rotor_m, first year on the market
local MODELS = {
   {"V80-2.0", 2000, 78, 80, 1990},
   {"E-82", 2300, 98, 82, 2000},
   {"SG-2.6", 2600, 90, 114, 2005},
   {"N117-3.6", 3600, 120, 117, 2010},
   {"V136-4.2", 4200, 132, 136, 2015},
   {"SG-6.6", 6600, 135, 170, 2020},
}

local LOC_PREFIX = {"Mál", "Mal", "Cór", "Cor", "Val", "Søn", "Son", "Bel", "Kir",
                    "Lün", "San", "Port", "Ríe", "Ber", "Ål", "Al", "Mon", "Tor",
                    "Vik", "Esc"}
local LOC_SUFFIX = {"aga", "dova", "mont", "burg", "holm", "ena", "sted", "ia",
                    "ova", "ville", "by", "ford", "ano", "ijo", "kirk"}
local PROD_A = {"Viento", "Vent", "Wind", "Vind", "Éolien", "Aeolus", "Boreas",
                "Zephyr", "Mistral", "Sirocco", "Tramontana", "Bora"}
local PROD_B = {"Power", "Energía", "Énergie", "Kraft", "Energy", "Coop", "Group"}
local SURNAMES = {"García", "Müller", "Rossi", "Dubois", "Andersson", "Nielsen",
                  "Smith", "Tanaka", "Silva", "Novák", "Kowalski", "Ødegaard",
                  "Ibáñez", "Łukasiewicz", "Østergaard", "Peña", "Côté", "Weiß"}
local CUST_SUFFIX = {"Family", "& Co", "Industries", "Council"}

local function pick(list, a, b, c)
   return list[rnd_int(1, #list, a, b, c)]
end

-- A deterministic UUID.
function make_uuid(salt, id)
   local function hex(n, k) return string.format("%0" .. k .. "x", floor(rnd(S_UUID, salt, id, n) * 16 ^ k)) end
   return hex(1, 8) .. "-" .. hex(2, 4) .. "-4" .. hex(3, 3) .. "-a" .. hex(4, 3) .. "-" .. hex(5, 6) .. hex(6, 6)
end

-- The generator's view of the options (set by htap_configure()).
G = {}

function htap_configure(o)
   G.regions = math.min(tonumber(o.regions), #REGIONS)
   G.locations = tonumber(o.locations)
   G.producers = tonumber(o.producers)
   G.windmills = tonumber(o.windmills)
   G.customers = tonumber(o.customers)
   G.first_year = tonumber(o.first_year)
   G.years = tonumber(o.years)
   G.live_years = tonumber(o.live_years)
   G.first_day = days_from_civil(G.first_year, 1, 1)
   -- The prepared data ends here (exclusive); the writers go on from it.
   G.end_day = days_from_civil(G.first_year + G.years, 1, 1)
   G.zone_by_region = (o.zone_grain == "region")
   htap_set_seed(o.seed)
   -- Consumption is scaled so that the windmills produce about what the
   -- customers consume, whatever the sizes: deficit hours come from low wind
   -- and peaks, not from the options.
   G.consumption_scale = 1
   local capacity, size = 0, 0
   local n = math.min(G.windmills, 2000)
   for w = 1, n do capacity = capacity + windmill(w).capacity_kw end
   capacity = capacity / n * G.windmills
   n = math.min(G.customers, 5000)
   for c = 1, n do size = size + customer(c).size end
   size = size / n * G.customers
   -- About 30% of the capacity on average, 24 hours, 95% of it consumed.
   G.consumption_scale = capacity * 0.30 * 24 * 0.95 / size
end

function region(r)
   local d = REGIONS[r]
   return {id = r, name = d[1], continent = d[2], timezone = d[3], climate = d[4]}
end

function location(l)
   local r = (l - 1) % G.regions + 1
   local name = pick(LOC_PREFIX, S_NAME, 1, l) .. pick(LOC_SUFFIX, S_NAME, 2, l) .. " " .. l
   if rnd(S_NAME, 3, l) < 0.1 then name = name:lower() end
   return {id = l, region_id = r, name = name,
           latitude = string.format("%.6f", -60 + rnd(S_LOC, 1, l) * 130),
           longitude = string.format("%.6f", -180 + rnd(S_LOC, 2, l) * 360),
           wind_class = rnd_int(1, 4, S_LOC, 3, l),
           continent = REGIONS[r][2]}
end

function producer(p)
   return {id = p, uuid = make_uuid(S_PROD, p),
           name = pick(PROD_A, S_NAME, 4, p) .. " " .. pick(PROD_B, S_NAME, 5, p) .. " " .. p,
           country = REGIONS[rnd_int(1, G.regions, S_PROD, 1, p)][1],
           kind = rnd_int(1, 4, S_PROD, 2, p),
           since = G.first_day - rnd_int(0, 20 * 365, S_PROD, 3, p),
           active = 1}
end

local windmill_cache = {}

function windmill(w)
   local m = windmill_cache[w]
   if m ~= nil then return m end
   -- Installed between 10 years before the data and its last year; newer
   -- models are bought later.
   local first = G.first_day - 10 * 365
   local installed = first + floor(rnd(S_MILL, 1, w) * (G.end_day - 365 - first))
   local iy = day_info(installed).y
   local choices = {}
   for _, md in ipairs(MODELS) do
      if md[5] <= iy then choices[#choices + 1] = md end
   end
   local md = choices[rnd_int(math.max(1, #choices - 2), #choices, S_MILL, 2, w)]
   local retired
   if rnd(S_MILL, 3, w) < 0.15 then
      retired = installed + 365 * rnd_int(8, 25, S_MILL, 4, w)
   end
   local l = rnd_int(1, G.locations, S_MILL, 5, w)
   local loc = location(l)
   m = {id = w, uuid = make_uuid(S_MILL, w), millid = (w - 1) % 400 + 1,
        producer_id = rnd_int(1, G.producers, S_MILL, 6, w),
        location_id = l, location = loc.name, continent = loc.continent,
        wind_class = loc.wind_class, region_id = loc.region_id,
        model = md[1], capacity_kw = md[2], hub_height_m = md[3], rotor_m = md[4],
        latitude = string.format("%.6f", tonumber(loc.latitude) + (rnd(S_MILL, 7, w) - 0.5) / 50),
        longitude = string.format("%.6f", tonumber(loc.longitude) + (rnd(S_MILL, 8, w) - 0.5) / 50),
        installed = installed, retired = retired,
        strrecordtype = string.char(65 + rnd_int(0, 25, S_MILL, 9, w), 65 + rnd_int(0, 25, S_MILL, 10, w),
                                    65 + rnd_int(0, 25, S_MILL, 11, w))}
   windmill_cache[w] = m
   return m
end

-- Kind shares: residential 70%, business 20%, industry 3%, public 7%.
local function customer_kind(c)
   local x = rnd(S_CUST, 1, c)
   if x < 0.70 then return 1 elseif x < 0.90 then return 2 elseif x < 0.93 then return 3 end
   return 4
end
local KIND_SIZE = {12, 220, 5000, 600}   -- kWh a day, before the scale

local customer_cache = {}

function customer(c)
   local cu = customer_cache[c]
   if cu ~= nil then return cu end
   local kind = customer_kind(c)
   local since = G.first_day - 5 * 365 + floor(rnd(S_CUST, 2, c) * ((G.years + 5) * 365))
   local until_day
   if rnd(S_CUST, 3, c) < 0.15 then
      until_day = since + 365 + floor(rnd(S_CUST, 4, c) * 15 * 365)
   end
   local l = rnd_int(1, G.locations, S_CUST, 5, c)
   local loc = location(l)
   cu = {id = c, uuid = make_uuid(S_CUST, c), kind = kind,
         name = pick(SURNAMES, S_NAME, 6, c) .. " " .. CUST_SUFFIX[kind] .. " " .. c,
         location_id = l, region_id = loc.region_id,
         climate = CLIMATES[REGIONS[loc.region_id][4]],
         since = since, until_day = until_day,
         size = KIND_SIZE[kind] * (0.5 + rnd(S_CUST, 6, c) * 1.5)}
   customer_cache[c] = cu
   return cu
end

function customer_active(cu, z)
   return cu.since <= z and (cu.until_day == nil or z < cu.until_day)
end

-- Contracts: from the customer's start, periods of 3 to 8 years, each with
-- one to three producers whose shares sum to 1. The last period is open
-- (valid_to 9999-12-31) unless the customer stopped.
local SHARES = {{"1.0000"}, {"0.6000", "0.4000"}, {"0.5000", "0.3000", "0.2000"}}
OPEN_END = "9999-12-31"

function contracts(c)
   local cu = customer(c)
   local out = {}
   local from = cu.since
   local stop = cu.until_day
   local period = 0
   while true do
      period = period + 1
      local to = from + 365 * rnd_int(3, 8, S_CONTRACT, 1, c, period)
      local last = to >= G.end_day or (stop ~= nil and to >= stop)
      if stop ~= nil and to > stop then to = stop end
      local n = rnd_int(1, 3, S_CONTRACT, 2, c, period)
      for k = 1, n do
         out[#out + 1] = {customer_id = c,
                          producer_id = rnd_int(1, G.producers, S_CONTRACT, 3 + k, c, period),
                          share = SHARES[n][k],
                          premium_kwh = string.format("%.5f", rnd(S_CONTRACT, 7, c, period) * 0.02),
                          valid_from = from,
                          valid_to = (last and stop == nil) and nil or to}
      end
      if last then break end
      from = to
   end
   return out
end

-- Tariffs: a version per region from first_year - 1 on, a new one every
-- 1 January and, some years, 1 July. Prices rise 1 to 5% a version, now
-- and then they drop (a regulatory change).
local KIND_PRICE = {0.20, 0.16, 0.11, 0.15}
local BAND_FACTOR = {0.6, 1.0, 1.5}

function tariff_season_factor(climate, season)
   if season == 1 then return climate == "cold" and 1.20 or 1.10 end
   if season == 3 then return climate == "hot" and 1.15 or 0.95 end
   return 1.0
end

function tariff_versions(r)
   local out = {}
   local level = 1.0
   local climate = REGIONS[r][4]
   for y = G.first_year - 1, G.first_year + G.years - 1 do
      local starts = {days_from_civil(y, 1, 1)}
      if rnd(S_TARIFF, 1, r, y) < 0.3 then starts[2] = days_from_civil(y, 7, 1) end
      for k, from in ipairs(starts) do
         if rnd(S_TARIFF, 2, r, y * 2 + k) < 0.08 then
            level = level * 0.90
         else
            level = level * (1.01 + rnd(S_TARIFF, 3, r, y * 2 + k) * 0.04)
         end
         local to = starts[k + 1] or days_from_civil(y + 1, 1, 1)
         local rows = {}
         for kind = 1, 4 do
            for season = 1, 4 do
               for band = 1, 3 do
                  rows[#rows + 1] = {kind = kind, season = season, band = band,
                     price = string.format("%.5f", KIND_PRICE[kind] * BAND_FACTOR[band] *
                                           tariff_season_factor(climate, season) * level)}
               end
            end
         end
         out[#out + 1] = {valid_from = from,
                          valid_to = (to >= G.end_day) and nil or to,
                          rows = rows}
      end
   end
   return out
end

-- Facts ------------------------------------------------------------------------

local SEASON_WIND = {1.25, 1.0, 0.8, 1.1}
local STORM_P = {0.02, 0.004, 0.002, 0.01}

-- Wind at a location (m/s): its class, season, hour of day, a draw per hour;
-- storm days stop the windmills between 10:00 and 22:00.
local function location_wind(l, wind_class, z, h, season)
   local base = 3.5 + 1.5 * wind_class
   local diurnal = (h < 7 or h > 21) and 1.1 or ((h >= 12 and h <= 16) and 0.9 or 1.0)
   local w = base * SEASON_WIND[season] * diurnal * (0.35 + 1.3 * rnd(S_WIND, l, z, h))
   if h >= 10 and h <= 22 and rnd(S_STORM, l, z) < STORM_P[season] then
      w = 25 + rnd(S_STORM, l, z, h) * 8
   end
   return w
end

-- A power curve: cut-in 3 m/s, rated 12 m/s, cut-out 25 m/s.
local function curve(w)
   if w < 3 or w >= 25 then return 0 end
   if w >= 12 then return 1 end
   local x = (w - 3) / 9
   return x * x * x
end

-- One windmill, one hour: nil when it is not installed, otherwise kwh,
-- wind_ms, status (index into STATUSES).
function production_hour(m, z, h)
   if z < m.installed or (m.retired ~= nil and z >= m.retired) then return nil end
   local di = day_info(z)
   local wind = location_wind(m.location_id, m.wind_class, z, h, di.season) *
                (0.95 + 0.1 * rnd(S_WIND, m.id, z, h + 100))
   local status = 1
   local factor = curve(wind)
   -- Planned maintenance: two days a year, at a day of the year of its own.
   local doy = z - days_from_civil(di.y, 1, 1)
   local mday = rnd_int(0, 360, S_MAINT, m.id, di.y)
   if doy == mday or doy == mday + 1 then
      status, factor = 4, 0
   elseif wind >= 25 then
      status, factor = 3, 0
   else
      -- Failures, more frequent with age: a stopped day.
      local age = (z - m.installed) / 365
      if rnd(S_FAIL, m.id, z) < 0.002 * (1 + age / 5) then
         status, factor = 3, 0
      elseif factor > 0 and rnd(S_REDUCED, m.id, z, h) < 0.01 then
         -- Curtailed by the grid.
         status, factor = 2, factor * 0.5
      end
   end
   return m.capacity_kw * factor, wind, status
end

-- Consumption: the day of a kind (weekday, weekend), the season in the
-- region's climate, a growth of 1% a year, a draw per customer and day.
local KIND_WEEKEND = {1.2, 0.3, 0.8, 0.4}
local CLIMATE_SEASON = {
   {1.0, 1.1, 1.6, 1.1},    -- hot: air conditioning in summer
   {1.3, 1.0, 1.1, 1.0},    -- temperate
   {1.7, 1.1, 0.9, 1.2},    -- cold: heating in winter
}
-- Hourly profiles per kind (relative weights for hours 0..23).
local KIND_HOURS = {
   {3, 2, 2, 2, 2, 3, 5, 8, 7, 5, 4, 4, 5, 5, 4, 4, 5, 7, 9, 10, 9, 8, 6, 4},  -- residential
   {1, 1, 1, 1, 1, 1, 2, 5, 9, 10, 10, 10, 9, 10, 10, 10, 9, 7, 4, 2, 2, 1, 1, 1}, -- business
   {8, 8, 8, 8, 8, 8, 9, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 9, 9, 9, 9, 8, 8}, -- industry
   {2, 2, 2, 2, 2, 2, 3, 6, 9, 10, 10, 10, 9, 9, 9, 9, 8, 7, 6, 5, 4, 3, 2, 2},  -- public
}
local profile_cache = {}

-- The share of a day's consumption in each hour (sums to 1), with the
-- climate's afternoon cooling in hot summers and evening heating in cold
-- winters.
function hour_profile(kind, climate, season)
   local key = kind * 100 + climate * 10 + season
   local p = profile_cache[key]
   if p ~= nil then return p end
   p = {}
   local sum = 0
   for h = 0, 23 do
      local v = KIND_HOURS[kind][h + 1]
      if climate == 1 and season == 3 and h >= 13 and h <= 18 then v = v * 1.8 end
      if climate == 3 and season == 1 and h >= 17 and h <= 22 then v = v * 1.8 end
      p[h] = v
      sum = sum + v
   end
   local bands = {0, 0, 0}
   local max = 0
   for h = 0, 23 do
      p[h] = p[h] / sum
      bands[BAND_OF_HOUR[h]] = bands[BAND_OF_HOUR[h]] + p[h]
      if p[h] > max then max = p[h] end
   end
   p.bands = bands
   p.max = max
   profile_cache[key] = p
   return p
end

-- One customer, one day: nil when inactive, otherwise kwh, the profile.
function customer_day(cu, z)
   if not customer_active(cu, z) then return nil end
   local di = day_info(z)
   local f = cu.size * G.consumption_scale *
             (di.weekend and KIND_WEEKEND[cu.kind] or 1.0) *
             CLIMATE_SEASON[cu.climate][di.season] *
             (1 + 0.01 * (di.y - G.first_year)) *
             (0.85 + 0.3 * rnd(S_CDAY, cu.id, z))
   return f, hour_profile(cu.kind, cu.climate, di.season)
end

function peak_kw(cu, z, kwh, profile)
   return kwh * profile.max * (1.1 + 0.4 * rnd(S_PEAK, cu.id, z))
end

-- Formats --------------------------------------------------------------------

function d3(x) return string.format("%.3f", x) end
function sql_day(z) return z == nil and OPEN_END or day_info(z).s end
