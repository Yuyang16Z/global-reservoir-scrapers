# Luxembourg AGE reservoir level

This scraper accumulates the official recent observations for AGE station 40,
`Barrage Esch-Sauer`, associated with `Lac de la Haute-Sure`.

## Why it is scheduled twice daily

The public AGE graph data exposes only a rolling window of about seven days (five on
the old inondations.lu API). The workflow runs at `04:17` and `16:17 UTC` every day.
These times are approximately `05:17/17:17` in Luxembourg winter time and
`06:17/18:17` in summer time.

- The first run normally captures the previous complete Luxembourg calendar day.
- The second run recovers delayed source updates, transient failures, and revisions.
- The multi-day overlap allows missed runs to be repaired without hourly polling.
- A non-round minute reduces GitHub Actions congestion at the top of the hour.

The workflow fails when the accumulated series is more than three local calendar days
behind, making source or scheduler problems visible in GitHub Actions.

## Measurement and quality rules

- Source: the station 40 graph JSON of the AGE flood portal (inondations.public.lu since
  about 2026-09-15; the old inondations.lu graph API before). The series is selected by
  `ts_path` `0/40/...`, parameter `W` and unit `m`, and must hold absolute elevations.
- Second source: the `Esch-Sure` column of the dataset's own CSV export ("Measured Water
  Levels local time - Export by station"), the last seven local days at 15 minutes. From
  2026-12-16 10:00 the graph JSON of every station stopped growing while this export went
  on. Both are read each run and their readings merged before the daily means; where both
  have a quarter hour the graph JSON value is kept, and `source_disagreements` counts
  differences. One source failing is a workflow warning (`source_errors`), both is an error.
- The old API flagged each point `simulated`; only `simulated=false` was accepted. The
  new JSON has no such flag: it is the portal's measured-level series and no forecast
  series is configured for this station, so its points are taken as measured.
- The daily value is the arithmetic mean of all regular 15-minute observations in the
  `Europe/Luxembourg` calendar day.
- Complete days contain 96 samples normally, 92 at the spring DST transition, and 100
  at the autumn DST transition.
- Partial days, malformed points, simulated values, and unknown simulation status are
  excluded. No interpolation or gap filling is performed.
- `water_level_masl (m NN)` is an official water elevation above Luxembourg's stated
  `m NN` vertical reference; it is not a relative gauge-height proxy.

Every run merges the current rolling window into the existing CSV by date. Older rows
are never replaced by a shorter source window. Dates still visible to the source may be
revised when AGE republishes a changed value.

## Outputs

```text
data/luxembourg/age/
|-- metadata/
|   |-- luxembourg_age_reservoirs.csv
|   `-- luxembourg_age_quality_periods.csv
|-- timeseries/daily/LUX_AGE_40.csv
|-- raw/daily/station_40_window_YYYY-MM-DD.json.gz   (graph JSON)
|-- raw/daily/station_40_export_YYYY-MM-DD.csv.gz    (CSV export, all stations)
`-- run_logs/YYYYMMDDTHHMMSSZ_summary.json
```

Only one compressed raw response per source is retained per UTC retrieval date.
This preserves audit evidence without storing two large duplicate snapshots every day.
The repeated quality explanation is stored once in `luxembourg_age_quality_periods.csv`
instead of being repeated on every observation row.

## Run locally

```bash
OUTPUT_DIR=/tmp/luxembourg-age \
  python scrapers/luxembourg/age/luxembourg_age_scraper.py
```

## Official sources and licence

- Dataset and CC0 licence: https://data.public.lu/en/datasets/niveau-deau/
- Graph data: https://inondations.public.lu/content/dam/inondations/ctie/datas/Esch-Sure.json
  (read by the new portal's own graph component; until about 2026-09-15 the source was
  https://inondations.lu/api/station/graph-data/40, which now redirects to the new homepage)
- CSV export: https://inondations.public.lu/dam-assets/ctie/datas/Water-Levels-Localstation.csv
- Station page: https://inondations.public.lu/fr/sure/sure/barrage-esch-sauer.html
- Station sheet: http://geoportail.eau.etat.lu/pdf/hydrometrie/FichesStations/40-Esch-Sure.pdf
- Full historical data request: https://eau.gouvernement.lu/fr/demarches/demande-de-donnees.html

The official water-level dataset is published under CC0 1.0 Universal. Attribution is
not a licence condition, but the repository retains AGE provenance and processing notes.
The separately requested historical archive must be checked against any terms supplied
with that archive before it is added.
