#!/usr/bin/env sysbench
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
-- windmills_htap: an HTAP workload for the DuckDB secondary engine. Wind
-- farms produce, customers consume, producers are paid; writers, live
-- readers and reporters run together. Run from src/lua:
--   sysbench windmills_htap/windmills_htap.lua --help
-- See windmills_htap/README.md and DESIGN.md.
-- -----------------------------------------------------------------------------

require("windmills_htap/htap_common")
require("windmills_htap/htap_run")
