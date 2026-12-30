#!/usr/bin/env Rscript
# ==============================================================================
# compute_structure_flood_fraction_v1_1.R
#
# For every structure already flagged as flooded (flooded_structures_FF_Xft),
# compute how much of its footprint lies inside the SLR extent:
#
#   flood_area_m2  area of the footprint inside the SLR extent (m^2, EPSG:5070)
#   flood_frac     flood_area_m2 / footprint area, 0-1
#
# The existing flag is ST_Intersects (any contact at all). These two values let
# a user apply a tolerance (e.g. flood_frac >= 0.05) without changing the flag.
#
# Output, per state x scenario:
#   flood_frac_FF_Xft        side table: build_id, footprint_m2, flood_area_m2,
#                            flood_frac  (always written)
#   flood_frac_summary       one row per state x scenario with band counts
#   flooded_structures_FF_Xft  gains flood_area_m2 and flood_frac columns
#                            ONLY when add_columns is true (default: false)
#
# Usage:
#   Rscript compute_structure_flood_fraction_v1_1.R <config.yaml>
#       [--state FF] [--scenarios 0ft,1ft,3ft] [--add-columns]
#
# Config: structure_analysis_config_v3.yaml. Uses database, states,
# slr_scenarios and paths.log_dir. An optional section may be added:
#
#   flood_fraction:
#     overwrite_existing: true    # rebuild flood_frac_FF_Xft if it exists
#     add_columns: false          # also write the 2 columns into
#                                 # flooded_structures_FF_Xft
#
# Notes:
#   - NOAA polygons overlap one another, so the intersection pieces are unioned
#     per structure before the area is taken (same reason as Section 2.4).
#   - Invalid footprints are repaired with ST_MakeValid for this calculation
#     only; the stored geometry is not changed.
#   - A structure that only touches the extent along an edge is flagged by
#     ST_Intersects but has flood_area_m2 = 0. That is expected.
# ==============================================================================

suppressPackageStartupMessages({
  library(DBI)
  library(RPostgres)
  library(yaml)
  library(glue)
})

# ------------------------------------------------------------------------------
# Arguments and config
# ------------------------------------------------------------------------------
args <- commandArgs(trailingOnly = TRUE)
if (length(args) < 1) {
  stop("Usage: Rscript compute_structure_flood_fraction_v1_1.R <config.yaml> ",
       "[--state FF] [--scenarios 0ft,1ft,3ft] [--add-columns]")
}
config_file <- path.expand(args[1])
if (!file.exists(config_file)) stop("Config file not found: ", config_file)
config <- yaml::read_yaml(config_file)

states    <- as.character(config$states)
scenarios <- as.character(config$slr_scenarios)

i <- which(args == "--state")
if (length(i) == 1) {
  if (i == length(args)) stop("--state needs a 2-digit FIPS code")
  states <- args[i + 1]
}
i <- which(args == "--scenarios")
if (length(i) == 1) {
  if (i == length(args)) stop("--scenarios needs a comma-separated list, e.g. 0ft,1ft")
  scenarios <- strsplit(args[i + 1], ",")[[1]]
}

if (!all(grepl("^[0-9]{2}$", states)))       stop("Bad state FIPS: ", paste(states, collapse = " "))
if (!all(grepl("^([0-9]|10)ft$", scenarios))) stop("Bad scenario: ", paste(scenarios, collapse = " "))

ff          <- config$flood_fraction
overwrite   <- if (is.null(ff$overwrite_existing)) TRUE else isTRUE(ff$overwrite_existing)
add_columns <- isTRUE(ff$add_columns) || ("--add-columns" %in% args)

FIPS_TO_STATE <- c("01"="AL","06"="CA","09"="CT","10"="DE","11"="DC","12"="FL",
                   "13"="GA","22"="LA","23"="ME","24"="MD","25"="MA","28"="MS",
                   "33"="NH","34"="NJ","36"="NY","37"="NC","41"="OR","42"="PA",
                   "44"="RI","45"="SC","48"="TX","51"="VA","53"="WA")
unknown <- setdiff(states, names(FIPS_TO_STATE))
if (length(unknown) > 0) stop("FIPS not in FIPS_TO_STATE: ", paste(unknown, collapse = " "))

# ------------------------------------------------------------------------------
# Logging and notifications
# ------------------------------------------------------------------------------
log_dir <- path.expand(if (is.null(config$paths$log_dir)) "~/Science/Nora_SLR/SLR_log_files"
                       else config$paths$log_dir)
dir.create(log_dir, recursive = TRUE, showWarnings = FALSE)
batch_label <- if (length(states) == 1) FIPS_TO_STATE[[states]] else "ALL"
log_file <- file.path(log_dir, glue("flood_fraction_{batch_label}_",
                                    "{format(Sys.time(), '%Y-%m-%d_%H-%M-%S')}.txt"))
log_con <- file(log_file, open = "wt")

logmsg <- function(...) {
  line <- paste0(format(Sys.time(), "%Y-%m-%d %H:%M:%S"), "  ", paste0(...))
  cat(line, "\n", sep = "")
  writeLines(line, log_con)
  flush(log_con)
}

ntfy_topic <- "matt-tripper3-jobs"
notify <- function(msg) {
  try(system2("curl", c("-s", "-m", "10", "-d", shQuote(msg),
                        glue("https://ntfy.sh/{ntfy_topic}")),
              stdout = FALSE, stderr = FALSE), silent = TRUE)
}

# ------------------------------------------------------------------------------
# Database
# ------------------------------------------------------------------------------
con <- dbConnect(RPostgres::Postgres(),
                 dbname = config$database$name,
                 host   = config$database$host,
                 user   = Sys.getenv("USER"))

# v1_1: hide PostGIS NOTICEs (ST_IsValid reports each invalid footprint, e.g.
# "Ring Self-intersection"; those footprints are repaired below) and stop the
# return values of these calls printing to the console.
invisible(dbExecute(con, "SET client_min_messages = warning"))
invisible(dbExecute(con, "SET max_parallel_workers_per_gather = 8"))
invisible(dbExecute(con, "SET work_mem = '1GB'"))
invisible(dbExecute(con, "SET effective_io_concurrency = 200"))

invisible(dbExecute(con, "
  CREATE TABLE IF NOT EXISTS flood_frac_summary (
    statefp        text,
    scenario       text,
    n_flagged      bigint,
    n_zero_overlap bigint,
    n_lt_1pct      bigint,
    n_lt_5pct      bigint,
    n_lt_10pct     bigint,
    n_lt_25pct     bigint,
    n_lt_50pct     bigint,
    n_ge_90pct     bigint,
    elapsed_sec    numeric,
    run_time       timestamptz DEFAULT now(),
    PRIMARY KEY (statefp, scenario)
  )"))

logmsg("compute_structure_flood_fraction_v1_1.R")
logmsg("Config:      ", config_file)
logmsg("States:      ", paste(states, collapse = " "))
logmsg("Scenarios:   ", paste(scenarios, collapse = " "))
logmsg("overwrite_existing = ", overwrite, "   add_columns = ", add_columns)
logmsg("Log file:    ", log_file)

# ------------------------------------------------------------------------------
# Main loop
# ------------------------------------------------------------------------------
t_all <- Sys.time()
n_done <- 0; n_skipped <- 0; n_failed <- 0

for (fips in states) {
  st <- FIPS_TO_STATE[[fips]]
  t_state <- Sys.time()
  state_rows <- 0

  for (scn in scenarios) {
    flooded_tbl <- glue("flooded_structures_{fips}_{scn}")
    slr_tbl     <- glue("slr_{scn}_{fips}")
    frac_tbl    <- glue("flood_frac_{fips}_{scn}")

    if (!dbExistsTable(con, flooded_tbl) || !dbExistsTable(con, slr_tbl)) {
      logmsg(st, " ", scn, ": MISSING input table (", flooded_tbl, " or ", slr_tbl, "), skipped")
      n_failed <- n_failed + 1
      next
    }
    if (dbExistsTable(con, frac_tbl) && !overwrite) {
      logmsg(st, " ", scn, ": ", frac_tbl, " exists and overwrite_existing is false, skipped")
      n_skipped <- n_skipped + 1
      next
    }

    t0 <- Sys.time()
    ok <- tryCatch({

      # --- 1. side table: overlap area and fraction per flagged structure ------
      dbExecute(con, glue("DROP TABLE IF EXISTS {frac_tbl}"))
      dbExecute(con, glue("
        CREATE TABLE {frac_tbl} AS
        WITH f AS (
          SELECT build_id,
                 CASE WHEN ST_IsValid(geom) THEN geom
                      ELSE ST_MakeValid(geom) END AS geom
          FROM {flooded_tbl}
        )
        SELECT f.build_id,
               ST_Area(f.geom)                                    AS footprint_m2,
               LEAST(x.overlap_m2, ST_Area(f.geom))               AS flood_area_m2,
               LEAST(x.overlap_m2 / NULLIF(ST_Area(f.geom), 0), 1.0) AS flood_frac
        FROM f
        CROSS JOIN LATERAL (
          SELECT COALESCE(ST_Area(ST_Union(ST_Intersection(f.geom, p.geom))), 0) AS overlap_m2
          FROM {slr_tbl} p
          WHERE f.geom && p.geom AND ST_Intersects(f.geom, p.geom)
        ) x"))
      dbExecute(con, glue("CREATE INDEX {frac_tbl}_build_id_idx ON {frac_tbl}(build_id)"))
      dbExecute(con, glue("ANALYZE {frac_tbl}"))

      # --- 2. checks -----------------------------------------------------------
      n_flooded <- dbGetQuery(con, glue("SELECT count(*) AS n FROM {flooded_tbl}"))$n
      chk <- dbGetQuery(con, glue("
        SELECT count(*)                                    AS n,
               count(DISTINCT build_id)                    AS n_distinct,
               count(*) FILTER (WHERE flood_frac IS NULL)  AS n_null,
               count(*) FILTER (WHERE flood_area_m2 = 0)   AS n_zero,
               count(*) FILTER (WHERE flood_frac < 0.01)   AS lt1,
               count(*) FILTER (WHERE flood_frac < 0.05)   AS lt5,
               count(*) FILTER (WHERE flood_frac < 0.10)   AS lt10,
               count(*) FILTER (WHERE flood_frac < 0.25)   AS lt25,
               count(*) FILTER (WHERE flood_frac < 0.50)   AS lt50,
               count(*) FILTER (WHERE flood_frac >= 0.90)  AS ge90
        FROM {frac_tbl}"))
      if (chk$n != n_flooded) {
        stop("row count mismatch: ", frac_tbl, " has ", chk$n, ", ", flooded_tbl, " has ", n_flooded)
      }
      if (chk$n_null > 0) {
        logmsg(st, " ", scn, ": WARNING ", chk$n_null, " structures with zero-area footprint (flood_frac NULL)")
      }
      build_id_unique <- (chk$n == chk$n_distinct)
      if (!build_id_unique) {
        logmsg(st, " ", scn, ": WARNING build_id not unique (", chk$n, " rows, ", chk$n_distinct, " distinct)")
      }

      elapsed <- as.numeric(difftime(Sys.time(), t0, units = "secs"))

      # --- 3. summary row ------------------------------------------------------
      dbExecute(con, glue("DELETE FROM flood_frac_summary WHERE statefp = '{fips}' AND scenario = '{scn}'"))
      dbExecute(con, glue("
        INSERT INTO flood_frac_summary
          (statefp, scenario, n_flagged, n_zero_overlap, n_lt_1pct, n_lt_5pct,
           n_lt_10pct, n_lt_25pct, n_lt_50pct, n_ge_90pct, elapsed_sec)
        VALUES ('{fips}', '{scn}', {chk$n}, {chk$n_zero}, {chk$lt1}, {chk$lt5},
                {chk$lt10}, {chk$lt25}, {chk$lt50}, {chk$ge90}, {round(elapsed, 1)})"))

      pct <- function(x) if (chk$n > 0) sprintf("%.1f%%", 100 * as.numeric(x) / as.numeric(chk$n)) else "n/a"
      logmsg(st, " ", scn, ": ", format(chk$n, big.mark = ","), " flagged | ",
             "<1% ", pct(chk$lt1), " | <5% ", pct(chk$lt5), " | <10% ", pct(chk$lt10),
             " | <50% ", pct(chk$lt50), " | >=90% ", pct(chk$ge90),
             " | zero-overlap ", chk$n_zero, " | ", round(elapsed, 1), " s")

      # --- 4. optional: write the two columns into the flooded table -----------
      if (add_columns) {
        if (!build_id_unique) {
          logmsg(st, " ", scn, ": columns NOT added, build_id is not unique")
        } else {
          dbWithTransaction(con, {
            dbExecute(con, glue("
              ALTER TABLE {flooded_tbl}
                ADD COLUMN IF NOT EXISTS flood_area_m2 double precision,
                ADD COLUMN IF NOT EXISTS flood_frac    double precision"))
            n_upd <- dbExecute(con, glue("
              UPDATE {flooded_tbl} f
              SET flood_area_m2 = d.flood_area_m2,
                  flood_frac    = d.flood_frac
              FROM {frac_tbl} d
              WHERE f.build_id = d.build_id"))
            if (n_upd != n_flooded) {
              stop("UPDATE touched ", n_upd, " rows, expected ", n_flooded, "; rolled back")
            }
          })
          logmsg(st, " ", scn, ": flood_area_m2 and flood_frac written to ", flooded_tbl)
        }
      }

      state_rows <- state_rows + as.numeric(chk$n)
      TRUE
    }, error = function(e) {
      logmsg(st, " ", scn, ": FAILED - ", conditionMessage(e))
      FALSE
    })

    if (ok) n_done <- n_done + 1 else n_failed <- n_failed + 1
  }

  state_min <- round(as.numeric(difftime(Sys.time(), t_state, units = "mins")), 1)
  logmsg(st, " done: ", format(state_rows, big.mark = ","), " structure x scenario rows in ", state_min, " min")
  notify(glue("{st} flood fraction: {format(state_rows, big.mark = ',')} rows in {state_min} min"))
}

total_min <- round(as.numeric(difftime(Sys.time(), t_all, units = "mins")), 1)
logmsg("ALL DONE: ", n_done, " completed, ", n_skipped, " skipped, ", n_failed, " failed, ", total_min, " min")
notify(glue("Flood fraction run finished: {n_done} done, {n_skipped} skipped, {n_failed} failed, {total_min} min"))

dbDisconnect(con)
close(log_con)
if (n_failed > 0) quit(status = 1)
