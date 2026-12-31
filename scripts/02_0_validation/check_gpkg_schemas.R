# check_gpkg_schemas.R
#
# Check that the exported GeoPackages have the columns and layers listed in
# docs/schema_crossreference.md. Read-only: reads one row per layer.
#
# In RStudio:       set gpkg_dir below if needed, then click Source
# At the terminal:  Rscript check_gpkg_schemas.R
#                   Rscript check_gpkg_schemas.R /some/other/directory

library(sf)

# --- parameters -------------------------------------------------------------

gpkg_dir <- "~/Science/Nora_SLR/release_0225/gpkg_tract_structures_exports"

args <- commandArgs(trailingOnly = TRUE)
if (!interactive() && length(args) > 0) gpkg_dir <- args[1]
gpkg_dir <- path.expand(gpkg_dir)

expected_columns <- list(
  flooded_structures = c(
    "objectid", "shape_area", "shape_length",
    "build_id", "occ_cls", "prim_occ",
    "prop_addr", "prop_city", "prop_st", "prop_zip",
    "height", "sqmeters", "sqfeet",
    "fips", "censuscode",
    "prod_date", "source", "usng", "longitude", "latitude",
    "image_name", "image_date", "val_method", "remarks", "uuid",
    "tract_geoid", "flood_area_m2", "flood_frac", "geom"),
  flooded_tracts = c(
    "geoid", "namelsad", "statefp", "countyfp", "aland", "awater",
    "tract_area_ha", "slr_area_ha", "geom")
)

expected_layers <- paste0("SLR_", 0:10, "ft")
expected_files  <- 23

# --- check every layer in every file ----------------------------------------

if (!dir.exists(gpkg_dir)) stop("Directory not found: ", gpkg_dir)

problems <- character()

for (prefix in names(expected_columns)) {

  files <- list.files(gpkg_dir, pattern = paste0("^", prefix, "_[A-Z]{2}\\.gpkg$"),
                      recursive = TRUE, full.names = TRUE)
  cat(prefix, ": ", length(files), " files (expected ", expected_files, ")\n", sep = "")

  if (length(files) != expected_files) {
    problems <- c(problems, paste0(prefix, ": found ", length(files), " files"))
  }

  for (f in files) {

    layers         <- st_layers(f)$name
    missing_layers <- setdiff(expected_layers, layers)
    extra_layers   <- setdiff(layers, expected_layers)

    if (length(missing_layers) > 0) {
      problems <- c(problems, paste0(basename(f), ": missing layers ",
                                     paste(missing_layers, collapse = ", ")))
    }
    if (length(extra_layers) > 0) {
      problems <- c(problems, paste0(basename(f), ": extra layers ",
                                     paste(extra_layers, collapse = ", ")))
    }

    for (layer in intersect(expected_layers, layers)) {

      one_row <- st_read(f, query = paste0('SELECT * FROM "', layer, '" LIMIT 1'),
                         quiet = TRUE)
      columns <- setdiff(tolower(names(one_row)), "fid")

      missing_columns <- setdiff(expected_columns[[prefix]], columns)
      extra_columns   <- setdiff(columns, expected_columns[[prefix]])

      if (length(missing_columns) > 0) {
        problems <- c(problems, paste0(basename(f), " ", layer, ": missing ",
                                       paste(missing_columns, collapse = ", ")))
      }
      if (length(extra_columns) > 0) {
        problems <- c(problems, paste0(basename(f), " ", layer, ": extra ",
                                       paste(extra_columns, collapse = ", ")))
      }
    }
  }
}

# --- report -----------------------------------------------------------------

if (length(problems) == 0) {
  cat("\nAll schemas match.\n")
} else {
  cat("\n", length(problems), " problem(s) found:\n", sep = "")
  cat(paste0("  ", problems), sep = "\n")
}
