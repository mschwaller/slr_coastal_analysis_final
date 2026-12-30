# Pipeline doc: pending edits

Current version: **v4.4**.
Superseded items from the pre-Louisiana-correction list have been struck.

Status key: **[ ]** pending, **[x]** done, **[—]** no longer applicable.

---

## Start here: open items from the 2026-12-29 session

### Results so far

- [x] All 46 exported GeoPackages have the expected columns and layers
      (`check_gpkg_schemas.R`): 26 attributes + `geom` for structures, 8 + `geom`
      for tracts. No re-export needed on schema grounds.
- [x] `sec_occ`, `outbldg`, `h_adj_elev` and `l_adj_elev` contain no data in any
      of the 23 `usa_structures_FF` tables (14,196,149 structures).
- [x] Table 4 of the paper corrected with tracked changes
      (`Table_4_tracked.docx`).

### 1. Connecticut GEOID example (do this first)

The paper's example pair is wrong. `09015908100` / `09190908100` was described as
Windham County / Northeastern region, but 09190 is the Western region;
Northeastern is 09150. An older project note pairs the same tract with 09170. Do
not use any of these until checked. Both queries are read-only.

- [ ] **Get real matching pairs:**

      psql -d megaSLR -c "SELECT censuscode, tract_geoid, count(*) FROM usa_structures_09 GROUP BY 1,2 ORDER BY 3 DESC LIMIT 5;"

- [ ] **Test that tract numbers are unique in Connecticut.** No rows means the
      relaxed join is unambiguous. Any rows mean some structures may have been
      matched to the wrong tract or counted twice:

      psql -d megaSLR -c "SELECT right(geoid,6) AS tract, count(*), string_agg(geoid, ', ') FROM census_tracts_2025 WHERE statefp='09' GROUP BY 1 HAVING count(*)>1;"

- [ ] Put a verified pair in both Table 4 (`tract_geoid` description, currently
      `09015xxxxxx` / `09110xxxxxx`) and the Usage Notes.

### 2. Paper

- [ ] **Table 4 caption or note**, agreed direction for the four empty fields:
      "The fields sec_occ, outbldg, h_adj_elev and l_adj_elev are listed as
      "Unpopulated" in the Yang et al. schema and are not included here because
      they contained no data for any of the structures loaded from the source Esri
      geodatabases."
- [ ] **Optional sentence** on the other five omitted fields: "Five further fields
      in the FEMA distribution (prop_cnty, b_code, pop_median, pop_ci95_lower and
      pop_ci95_upper) are omitted because they are not part of the published
      schema."
- [ ] **Usage Notes:** cut or rewrite the passage on per-structure population
      values. Those fields are not in the files.
- [ ] Paste Table 4 into the full draft with Track Changes off in the draft, so
      the individual edits survive.
- [ ] Check the flooded tracts attribute table, if the paper has one.
- [ ] Review of the full paper, when ready.

### 3. Add to the repo

- [ ] `docs/schema_crossreference.md`
- [ ] `data_dictionary.md` (corrected; replaces `data_dictionary_1.md`). Also goes
      in the Dryad deposit.
- [ ] `scripts/02_0_validation/check_gpkg_schemas.R`, moved from `temp/`

### 4. Pipeline doc

- [ ] **§2.5:** label the `usa_structures_FF` column list as the database schema,
      not the exported schema.
- [ ] **§2.5 or §2.7:** state that `shape_area` and `shape_length` are in square
      degrees and degrees, not meters; use `sqmeters` for area.
- [ ] **§2.5:** the sentence "Users regenerating this dataset should prefer a
      pre-filter..." appears twice. Delete one.
- [ ] **§2.6 Outputs:** total flooded structure rows still says 17,608,770. Should
      be 17,615,333, as in §2.9.
- [ ] **§2.7:** point to `docs/schema_crossreference.md` as well as
      `data_dictionary.md`. "See Exported fields below" should say "above".
- [ ] **§2.9:** the flooded structures by scenario table is broken (escaped pipes,
      all on one line).
- [ ] **Script names out of date:** `export_flooded_structures_v2.R` → `v2_3`,
      `export_flooded_tracts_v2.R` → `v2_1`, `NOAA_SLR_downloader_v3.R` → `v4`
      (check each mention; some describe v3 deliberately).
- [ ] **Config names:** §1.2 and the §2 roadmap table cite
      `tracts_analysis_config_v2_1.yaml` and `_v3.yaml`. The repo has only
      `tracts_analysis_config_v2.yaml`. The structures export row should cite
      `structure_analysis_config_v3.yaml`.

### 5. READMEs and code comments

- [ ] **Main README:** link to `schema_crossreference.md`; pipeline doc is now
      `v4_4`; update downloader and tract export script names; add
      `02_0_validation/`, `02_9_make_tract_flooding_summary/` and
      `derived_analysis/` to the structure listing.
- [ ] **`scripts/02_2_ingest_tracts/README.md`:** says 49,502 tracts in 21 states
      and cites the v3 doc. Should be 53,154 in 23, and the commands omit DC (11)
      and PA (42).
- [ ] **Dryad README:** needs "Known data issues" and "Population data" sections,
      because the data dictionary refers to them.
- [ ] **`export_flooded_tracts_v2_1.R` header:** field list omits `countyfp`,
      `aland` and `awater`.
- [ ] **`2-01_flooded_structures_geocoded_17.R`:** `FEMA_KEEP` still includes
      `prop_cnty`, though its comment says it matches the published files. Decide
      whether to drop it.

---

## Done in v4.4

- [x] §2.4 tract count at 1 ft: 7,060 → 7,108
- [x] §2.9 flooded structures at 1 ft: 139,868 → 146,431
- [x] §2.9 total flooded structure rows: 17,608,770 → 17,615,333
- [x] §2.9 total tract×scenario rows: 93,525 → 93,573
- [x] §2.10 intro: 2,185 → 303, plus a note that figures were recomputed
- [x] §2.10.1 restructured into Spikes and Dips
- [x] §2.10.1 dip scan added: 4 cases, Table 2.10.1.A
- [x] §2.10.1 SC two-scenario V-shape (`45035010400`)
- [x] §2.10.1 TX degenerate intersection (`48489990000`)
- [x] §2.10.1 symmetry note: false positives under the spike test, a false
      negative in the TX case
- [x] §2.10.1 sliver structure claim softened to what was tested
- [x] §2.10.2 rewritten: 303 structures, no Louisiana
- [x] §2.10.3 errata section removed

## No longer applicable

- [—] §2.10.2 Louisiana rewrite — the section no longer has Louisiana content
- [—] Errata GeoPackage regeneration — retired
- [—] Louisiana positional classes, distance-to-water analysis, Lockport/Larose
      corridor, the 7,867 lower-bound argument
- [—] Verify the "~130 km of the coastline" claim — the sentence is gone
- [—] Class 3 grouped-by-position note — gone with the rewrite

---

## Still pending

### Small corrections

- [ ] **Figure 2.10.1.A caption**: "located 120 west of other vertices" →
      "120 km west".
- [ ] **Ribbon width**: §2.10.1 says "approximately 4 m wide". Measurements give
      7.89 m maximum thickness and ~3.7 m mean width over 120.3 km. State which
      is meant, or give both.
- [x] **§2.10.2 typo carried over** (searched 2026-12-29, none found): check for "identifyies" and "down-weigh" —
      these were in the retired §2.10.3 and should be gone, but worth a grep.
- [ ] **§2.9 GeoPackage sizes**: "23 files, 11 GB" and "23 files, 8.4 MB" were
      measured before the Louisiana rebuild. The LA structures file grew; re-measure
      and update both here and in the §2.7 / §2.8 totals (lines ~1046 and ~1145).

### §2.1 — source data

- [ ] **Where the truncated originals are kept.** The damaged 0225 files are at
      `release_0225/truncated_LA_1ft_0225/`, and the substituted files carry
      `00_README_LA_1ft_substitution.txt` alongside them. State this so the
      deposit is self-describing.
- [ ] **Release comparison (0225 vs 0426).** Atlantic (11 files, 2–11% smaller),
      Florida (11 files, 0.5–6% smaller) and West (11 files, 23–38% *larger*)
      were regenerated between releases; LA, TX and MS_AL are byte-identical.
      Supports the substitution argument and is a useful observation about NOAA
      release stability in its own right.
- [ ] **Null-geometry audit.** A sweep of all 66 regional tables for rows with
      attributes but no geometry found damage in exactly two: `slr_1ft_la`
      (153,617 of 732,810 rows, 21% — the truncation) and `slr_0ft_la` (6 rows).
      Worth reporting, and worth recommending as a standard post-ingest check: it
      verifies what actually landed in the database, which the file-size check
      cannot.
- [ ] **Curiosity, low impact: six null-geometry rows in `slr_0ft_la`.**
      All six carry `gridcode = 9014`, `id` values 1, 2, 5, 6, 30, 31, and
      `shape_area` at or near the layer's median (7.3 × 10⁻¹⁰ sq deg) — typical
      fragments, not outliers, total missing area on the order of square meters.
      The low `id` values argue against truncation at the end of the file. Cause
      not determined; no measurable effect. Note that the LA 0 ft shapefile is
      2,147,483,560 bytes — 88 bytes under the shapefile format's 2 GB limit —
      in both the 0225 and 0426 releases.
- [ ] **Stray Pacific file.** `Pacific_merged_slr_3_0ft.shp` sits in the 0225
      download directory (from an early config listing Pacific in
      `location_names`) but was never ingested. Note it so the file count in the
      deposit reconciles: 67 files present, 66 used.
- [ ] **Scope statement.** The 0426 archive also contains `_low_` polygons plus
      Alaska and Caribbean regions. State explicitly that the pipeline ingests
      `slr` (hydrologically connected) polygons only, and that unconnected
      low-lying areas are excluded by design.

### §2.5 — pre-filter

- [ ] **The union-of-scenarios fix was recommended but not applied.** The
      pipeline still uses `tract_10ft_intersections`
      (`prefilter.tract_table` in `structure_analysis_config_v3.yaml`). Decide
      whether to apply it now or leave it documented as a known limitation.
      Applying it would require reloading structures for the 7 Maine tracts and
      re-running their flooding tables.

### New material

- [ ] **Tract flooding summary table.** Proposed in
      `proposed_tract_flooding_summary_table.md`, pending Nora's comment. If
      adopted it needs its own section, probably after §2.8.

### Deposit

- [ ] **Deposit README**: which release each source file came from, why LA 1 ft
      differs, what `truncated_LA_1ft_0225/` contains, and that the 0225 release
      is no longer retrievable from NOAA.
- [ ] **Decide** whether the 0225 source shapefiles go into the Dryad deposit
      (~33 GB) or a separate archive.
- [ ] **Note on the export directory name**: the GeoPackage exports live under
      `release_0225/`, but the LA 1 ft layer derives from the 0426 file. A README
      at `gpkg_tract_structures_exports/` level would prevent the path name
      implying a purity the contents do not have.

### Configs to restore

- [x] *(Full lists are restored in the Mac copy as of 2026-12-29.)*
      `structure_analysis_config_v3.yaml` — `states` and `slr_scenarios` are
      scoped to LA / 1 ft (or LA / all scenarios after the export fix). Restore
      the full lists.
- [ ] `tracts_analysis_config_v2.yaml` — the full 23-state list is back, but the
      `states:` line above it is still commented out (`#states:`), so the file
      will not load. Remove the `#`. The comment above it also says 21 states.
- [ ] Both configs: export paths now point at
      `~/Science/Nora_SLR/release_0225/gpkg_tract_structures_exports/...`. This
      is a genuine correction and should stay.
- [ ] `create_state_subdivisions` path in `structure_analysis_config_v3.yaml`
      still points at the old `~/claude_projects/slr_analysis/...` repo layout.
