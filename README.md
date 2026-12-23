# Global Reservoir Scrapers

Scheduled government/agency reservoir scrapers for the Global Reservoir Dataset project
(PI: Prof. Ximing Cai, UIUC). Raw timeseries feeding a unified global reservoir dataset
targeted for **June 2026**.

Each country lives under `scrapers/<country>/` and writes outputs into the mirror path
`data/<country>/`. Countries with multiple data sources (e.g. Malaysia) have per-source
subfolders. Output formats follow [`schema.md`](./schema.md).

## Layout

```
.
├── schema.md                       # output format convention (follow this for new countries)
├── requirements.txt
├── scrapers/
│   ├── china/
│   │   ├── mwr/                    # legacy Selenium + OCR archive path
│   │   └── mwr_api/                # MWR realtime table API + font decoder
│   ├── india/
│   │   └── apwrims/                # APWRIMS recent reservoir observations
│   ├── japan/
│   │   └── opengov/                # OpenGov / MLIT dam reservoir pages
│   ├── luxembourg/
│   │   └── age/                     # AGE Haute-Sure reservoir level
│   ├── malaysia/
│   │   ├── README.md               # overview of all Malaysia sub-sources
│   │   ├── luas/                   # LUAS IWRIMS (Selangor reservoirs)
│   │   ├── mywater/                # MyWater JPS dams (nationwide, static metadata)
│   │   └── sarawak_rivers/         # DID Sarawak iHydro (rivers + rainfall, NOT reservoirs)
│   ├── morocco/
│   │   ├── README.md
│   │   └── abhsm/                  # ABHSM Souss-Massa daily barrage PDF
│   ├── southafrica/
│   │   └── dws_weekly/             # DWS Weekly State of the Reservoirs bulletin
│   ├── taiwan/
│   │   ├── README.md
│   │   └── wra/                    # WRA open data + disaster-prevention APIs
│   └── thailand/
│       ├── README.md
│       └── rid/                    # RID (Royal Irrigation Dept) — 35 large + 448 medium
├── data/                           # populated by scheduled workflows, committed back
│   ├── china/{mwr,mwr_api}/
│   ├── india/apwrims/
│   ├── japan/opengov/
│   ├── luxembourg/age/
│   ├── malaysia/{luas,mywater,sarawak_rivers}/
│   ├── morocco/abhsm/
│   ├── southafrica/dws_weekly/
│   ├── taiwan/wra/
│   └── thailand/rid/
└── .github/workflows/
    ├── china_mwr_api.yml           # cron 00:20, 04:20, 08:20 + 12:20 UTC
    ├── india_apwrims.yml           # cron 03:00 + 12:00 UTC
    ├── japan_opengov.yml           # cron 01:20 UTC
    ├── luxembourg_age.yml          # cron 04:17 + 16:17 UTC
    ├── malaysia_luas.yml           # cron 02:00 + 14:00 UTC
    ├── malaysia_mywater.yml        # manual trigger only
    ├── malaysia_sarawak_rivers.yml # cron 22:05, 02:05, 06:05 + 10:05 UTC
    ├── morocco_abhsm.yml           # cron 07:30 + 15:30 UTC
    ├── southafrica_dws_weekly.yml  # cron 06:00 UTC every Tuesday
    ├── taiwan_wra.yml              # cron 01:45 + 13:45 UTC
    └── thailand_rid.yml            # cron 01:30 UTC Mondays
```

## Current coverage

### Reservoir data

| Country | Source | Cadence | Script | Status |
|---|---|---|---|---|
| Argentina (Comahue, Yacyretá, Salto Grande, Patagonia, San Juan, Río Grande) | CAMMESA daily hydro snapshot page (15 reservoirs: level, turbined, spilled) | rolling ~32-day window, 2× per day, full-window re-fetch | `scrapers/argentina/cammesa_hidro/argentina_cammesa_hidro_scraper.py` | ✅ v1 (2026-09-28) |
| Bolivia (Zongo, Taquesi, Corani, Misicuni, Miguilla, Kanata, San Jacinto) | CNDC daily hydrological data JSON (29 reservoirs and ponds: flow, start/end-of-day volume) | rolling 30-date window, 4x per day, full-window re-fetch | `scrapers/bolivia/cndc_datos_hidrologicos/bolivia_cndc_datos_hidrologicos_scraper.py` | ✅ v1 (2026-10-14) |
| China (nationwide) | MWR 全国大型水库实时水情 API + font decoder (~570 reservoirs) | daily snapshot, 1× per day | `scrapers/china/mwr_api/china_mwr_api_scraper.py` | ✅ v1 (2026-06-29) |
| India (AP / Telangana / Krishna basin) | APWRIMS public API (118 reservoirs) | recent-observation window, 2× per day | `scrapers/india/apwrims/india_apwrims_scraper.py` | ✅ v1 (2026-06-19) |
| Japan (nationwide) | OpenGov / MLIT dam reservoir pages | daily scrape, 1× per day | `scrapers/japan/opengov/japan_opengov_scraper.py` | ✅ v1 (2026-04-22) |
| Luxembourg (Haute-Sure) | AGE station 40 graph API | rolling five-day window, 2× per day | `scrapers/luxembourg/age/luxembourg_age_scraper.py` | ✅ v1 (2026-07-21) |
| Malaysia (Selangor) | LUAS IWRIMS JSON API (8 dams + 1 barrage) | daily snapshot, 2× per day | `scrapers/malaysia/luas/malaysia_luas_scraper.py` | ✅ v1 (2026-04-21) |
| Malaysia (nationwide) | MyWater Portal — JPS dams (16 static metadata) | **manual trigger only** (source static) | `scrapers/malaysia/mywater/mywater_jps_scraper.py` | ✅ v1 (2026-04-22) |
| Morocco (Souss-Massa) | ABHSM daily barrage situation PDF (9 dams) | daily snapshot + raw PDF, 2× per day | `scrapers/morocco/abhsm/morocco_abhsm_scraper.py` | ✅ v1 (2026-04-29) |
| Morocco (nationwide) | Maa Dialna (Ministry of Equipment and Water) dam situation: page + get-bassin JSON (national, 9 basins, 69 dams: fill ratio, last year's, storage) | daily snapshot, 2× per day | `scrapers/morocco/maadialna/morocco_maadialna_scraper.py` | ✅ v1 (2026-12-01) |
| South Africa (nationwide) | DWS Weekly State of the Reservoirs PDF (~222 reservoirs) | weekly snapshot, every Tuesday | `scrapers/southafrica/dws_weekly/dws_weekly_scraper.py` | ✅ v1 (2026-04-28) |
| Taiwan (nationwide) | WRA open data (one-day daily-operations snapshot) | daily snapshot, 2× per day (history API retired 2026-06) | `scrapers/taiwan/wra/taiwan_wra_scraper.py` | ✅ v1 (2026-04-22) |
| Thailand (nationwide) | RID Royal Irrigation Dept JSON API (35 large + 448 medium) | weekly run, rolling 15-day backfill | `scrapers/thailand/rid/thailand_rid_scraper.py` | ✅ v1 (2026-04-22) |
| Turkey (Konya) | KOSKİ dam readings pages (Altınapa, Bağbaşı, Bozkır, Afşar: gauge height, elevation, volume, fill ratio) | rolling six-year window, weekly, full-window re-read | `scrapers/turkey/koski/turkey_koski_scraper.py` | ✅ v1 (2026-10-15) |
| Turkey (İzmir) | İZSU dam water status, İzmir open-data API (water volume, fill ratio, water elevation; eight facilities from 2009-03-12, five dams on the latest day) | permanent archive by year, daily, each new or changed date stored as served | `scrapers/turkey/izsu/turkey_izsu_scraper.py` | ✅ v1 (2026-11-27) |

The retired China MWR screenshot/OCR collection is preserved read-only under
[`data/china/mwr_ocr_archive/`](data/china/mwr_ocr_archive/). All new China MWR
collection writes only to `data/china/mwr_api/`.

### River / rainfall discharge layer (NOT reservoir data — cross-reference only)

| Country | Source | Cadence | Script | Status |
|---|---|---|---|---|
| Malaysia (Sarawak) | DID Sarawak iHydro (~269 river + rainfall + IG stations) | 2× per day | `scrapers/malaysia/sarawak_rivers/sarawak_ihydro_scraper.py` | ✅ v1 (2026-04-22) |

Other countries (Argentina's permanent-archive sources, Australia, Zambia, Central Asia, etc.)
are scraped locally from `~/Desktop/work/resovoir data/` and are not yet
migrated here.

## Running locally

```bash
pip install -r requirements.txt

# LUAS (Selangor reservoirs)
python scrapers/malaysia/luas/malaysia_luas_scraper.py

# China MWR large reservoirs
python scrapers/china/mwr_api/china_mwr_api_scraper.py

# India APWRIMS reservoirs
python scrapers/india/apwrims/india_apwrims_scraper.py

# Japan OpenGov reservoirs
python scrapers/japan/opengov/japan_opengov_scraper.py

# Luxembourg AGE Haute-Sure reservoir level
python scrapers/luxembourg/age/luxembourg_age_scraper.py

# MyWater JPS dams metadata
python scrapers/malaysia/mywater/mywater_jps_scraper.py

# Sarawak river gauges
python scrapers/malaysia/sarawak_rivers/sarawak_ihydro_scraper.py

# Morocco ABHSM current barrage PDF
python scrapers/morocco/abhsm/morocco_abhsm_scraper.py

# South Africa DWS weekly bulletin
python scrapers/southafrica/dws_weekly/dws_weekly_scraper.py

# Taiwan WRA reservoirs
python scrapers/taiwan/wra/taiwan_wra_scraper.py

# Thailand RID reservoirs
python scrapers/thailand/rid/thailand_rid_scraper.py

# Output dir defaults to the scraper's folder; override with OUTPUT_DIR:
OUTPUT_DIR=/tmp/luas python scrapers/malaysia/luas/malaysia_luas_scraper.py
```

## Scheduled runs

GitHub Actions runs each country's workflow on a cron and commits new data
back to the repo. See `.github/workflows/` for the exact schedules.

GitHub cron is best-effort, and in practice much looser than "a few minutes".
Measured over 2026-09-17..24 (400 runs):

- scheduled runs typically started 4–5 hours after their cron time (median
  about 4.8 h);
- schedules of up to four runs a day were all delivered, only late;
- faster schedules were thinned to about six runs a day: `japan_prefectural`
  (`*/30`) ran 43 of 336 scheduled times and `japan_prefectural_static`
  (hourly) 41 of 168, leaving 5–8 observed hours per prefecture per day
  instead of 24.

So place runs such that a five-hour delay still lands inside the source's
retention window, and do not rely on cron for spacing under about six hours.

### Hourly sources: external trigger

`workflow_dispatch` runs start within about a minute and are not thinned, so
the two hourly Japanese workflows (current snapshots with no backfill) need an
external scheduler calling the dispatch API for a complete hourly series:

1. Create a fine-grained personal access token for this repository only, with
   the single permission **Actions: Read and write**.
2. Test it; `204` means the run was queued:

   ```bash
   curl -i -X POST \
     -H "Authorization: Bearer $TOKEN" \
     -H "Accept: application/vnd.github+json" \
     -H "X-GitHub-Api-Version: 2022-11-28" \
     https://api.github.com/repos/Yuyang16Z/global-reservoir-scrapers/actions/workflows/japan_prefectural.yml/dispatches \
     -d '{"ref":"main"}'
   ```

3. At an external cron service (for example cron-job.org), create the same
   request as two jobs: `japan_prefectural.yml` every 30 minutes and
   `japan_prefectural_static.yml` every hour.

Keep the cron schedules as a fallback. Each workflow's concurrency group
serialises a dispatched run and a scheduled one that meet.

## When a source stops answering

A scraper that fails on a GitHub-hosted runner can still work from a laptop, and
the reverse. `scripts/probe_source_reachability.py` reports DNS, TCP, TLS and
HTTP separately for each URL, from wherever it runs, so a dead site, a network
the site refuses and a moved page can be told apart:

```bash
python scripts/probe_source_reachability.py https://www.vra.com/ https://vra.com/
```

To run it on a runner, start the "Probe source reachability" workflow by hand
with the URLs, or list them in `scripts/probe_targets.txt` on a work branch and
push (the file documents its options). It commits nothing.
