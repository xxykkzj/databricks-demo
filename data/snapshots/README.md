# ABS 2021 snapshot (fallback only)

The pipeline downloads the 2021 Census and SEIFA 2021 from the ABS every time. These files are used **only** if ABS is
down (HTTP 5xx, a timeout, no connection, or a maintenance page instead of the file), or if you set
`--var abs_source=snapshot`. The 2021 figures don't change, so the fallback gives the same results. When it is used,
`download_sources` prints "ABS unavailable, using the 2021 Census snapshot committed in the repo" and the bronze `_source`
column and `source_manifest.json` say "repo snapshot".

**Source: Australian Bureau of Statistics, 2021 Census.** Census and SEIFA material © Commonwealth of Australia (ABS),
used under the [Creative Commons Attribution 4.0 International licence](https://creativecommons.org/licenses/by/4.0/),
per the [ABS copyright statement](https://www.abs.gov.au/website-privacy-copyright-and-disclaimer#copyright-and-creative-commons).
The files are filtered extracts, not the original files, and aren't endorsed by the ABS.

| File | From | Filter |
|---|---|---|
| `abs_census_2021/2021Census_G02_SA_POA.csv` | `2021Census_G02_AUST_POA.csv` in the 2021 General Community Profile DataPack, postal areas, short headers (`2021_GCP_POA_for_AUS_short-header.zip`) | Rows whose `POA_CODE_2021` starts with `POA5` (South Australia). All columns, values unchanged |
| `abs_census_2021/2021Census_G34_SA_POA.csv` | `2021Census_G34_AUST_POA.csv`, same DataPack | Same |
| `abs_census_2021/2021Census_G37_SA_POA.csv` | `2021Census_G37_AUST_POA.csv`, same DataPack | Same |
| `abs_census_2021/2021Census_G62_SA_POA.csv` | `2021Census_G62_AUST_POA.csv`, same DataPack | Same |
| `abs_seifa_2021/seifa_poa_2021_table1_sa.csv` | "Table 1" of `Postal Area, Indexes, SEIFA 2021.xlsx` (Socio-Economic Indexes for Areas, 2021, released 27 April 2023) | Postal areas starting with 5. The first five columns only: POA code, IRSD score and decile, IRSAD score and decile |

- DataPack URL: https://www.abs.gov.au/census/find-census-data/datapacks/download/2021_GCP_POA_for_AUS_short-header.zip
- SEIFA URL: https://www.abs.gov.au/statistics/people/people-and-communities/socio-economic-indexes-areas-seifa-australia/2021/Postal%20Area%2C%20Indexes%2C%20SEIFA%202021.xlsx
- Downloaded from the ABS by the pipeline on 2026-10-15; extracted on 2026-11-02.
- 341 postal areas in each Census file and 339 in SEIFA (SEIFA leaves out areas with too few people). About 200 KB in total.
- The ABS boundaries (geo.abs.gov.au) are a separate service and aren't included here.
