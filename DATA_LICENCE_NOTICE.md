# Data licence notice and public-release boundary

**Status: owner decision recorded 2026-08-04 — collection continues here;
publication is a separate, human-confirmed step. Read before reusing anything
under `data/`.**

The repository owner has decided that this repository is a *collection* point
for ongoing research, and that any release will be confirmed by a person
first. Scheduled scrapers therefore keep running and committing here.

Two things follow from that decision and are stated plainly so nobody is
misled later:

- This repository is **public**, so everything under `data/` is already
  world-readable and indexable. That is a stronger exposure than local storage,
  independent of anyone's intent to publish.
- Nothing in this repository constitutes permission to redistribute. The table
  below records, per source, what the originating agency actually allows.

This repository holds two different things under two different sets of terms:

- **the scraper code and workflows** — written by this project;
- **the contents of `data/`** — observations retrieved from national water
  agencies, each governed by that agency's own terms, not by this project.

Publishing the code is unproblematic. Republishing the retrieved observations
is only permitted where the originating agency allows it.

## Release assessment per source

Reuse status follows the project's licence register
(`水库数据讨论审计报告.md` and each country's `reservoir_metadata.csv` in the
delivery layer). The governing rule is `SCHEMA_DELIVERY.md` §11:

> Data marked `undeclared_review`, `restricted_use`, `mixed_review`, or
> `prohibited` must not be placed in an unconditional public redistribution
> package without the required review, separation, or written permission.

| `data/` path | Source | reuse_status | May be published as-is? |
|---|---|---|---|
| `japan/opengov` | MLIT via OpenGov.jp | `open_attribution` (CC BY 4.0) | Yes, with attribution |
| `luxembourg/age` | AGE Luxembourg | `open_no_attribution` (CC0 1.0) | Yes |
| `taiwan/wra` | Taiwan WRA via data.gov.tw | `open_attribution` (OGDL v1) | Yes, with attribution |
| `turkey/izsu` | İZSU via İzmir Büyükşehir Belediyesi's open-data portal | `open_attribution` (CC BY 4.0) | Yes, with attribution |
| `india/apwrims` | CWC / India-WRIS | `attribution_required_review` | Not until the OGDL version is pinned |
| `china/mwr`, `china/mwr_api` | MWR China | `undeclared_review` — source asserts copyright | **No** |
| `malaysia/luas` | LUAS Selangor | `undeclared_review` | **No** |
| `philippines/pagasa` | PAGASA-DOST | `undeclared_review` | **No** |
| `thailand/rid` | Royal Irrigation Department | `undeclared_review` | **No** |
| `southafrica/dws_weekly` | DWS South Africa | `undeclared_review` | **No** |
| `morocco/abhsm` | ABHSM (PDF bulletin) | `mixed_review` | **No** for the PDF-derived fields |
| `malaysia/sarawak_rivers` | Sarawak iHydro | `undeclared_review` | **No** |
| `burkinafaso/dgre` | DGRE Burkina Faso (decadal PDF notes) | `undeclared_review` | **No** |
| `lesotho/lhda` | LHDA Lesotho (homepage dam widget) | `undeclared_review` | **No** |
| `zambia/zra_kariba` | ZRA (Zambezi River Authority) | `undeclared_review` | **No** |
| `argentina/cammesa_hidro` | CAMMESA (daily hydro snapshot page) | `prohibited` — site terms forbid reproduction or distribution without CAMMESA's express authorisation | **No** |
| `costarica/cence_embalses` | ICE/CENCE (Boletin Intra-Diario reservoir levels) | `restricted_use` - "(c) ICE Todos los Derechos Reservados", no reuse permission | **No** |
| `jamaica/nwc_reservoirs` | NWC Jamaica (Dam & Reservoir Levels page) | `attribution_required_review` - personal and non-commercial reproduction allowed with NWC named as the source; commercial redistribution needs written permission | **No** (non-commercial copies citing NWC only) |
| `bolivia/cndc_datos_hidrologicos` | CNDC Bolivia (daily hydrological data of the hydro reservoirs) | `restricted_use` - "(c) 2026 CNDC ... Todos los derechos reservados", no reuse permission | **No** |
| `turkey/koski` | KOSKİ Konya (dam readings pages of Altınapa, Bağbaşı, Bozkır, Afşar) | `undeclared_review` - no reuse terms; footer "Tüm Hakları Saklıdır" (all rights reserved) | **No** |
| `morocco/maadialna` | Maa Dialna (Ministry of Equipment and Water, Morocco; national dam situation) | `undeclared_review` - no terms of use or reuse published (checked 2026-12-01) | **No** |

Counting the nine African deployments listed further down, most data paths
in this repository are in the "no" column, and the repository carries no
licence file of its own.

## Options if the exposure is to be reduced later

Recorded for reference, not as pending actions. Any of these would narrow the
gap between what is reachable and what is licensed:

1. **Make the repository private** (fastest, fully reversible). Scheduled
   scrapers keep working; note that Actions minutes on private repositories are
   metered. This restores compliance immediately without touching history.
2. **Remove the restricted sources' data** from the repository and keep only
   the four open ones, moving the rest to private storage. Note that deleting
   files does not remove them from git history — history rewriting or a fresh
   repository would be required for a clean result.
3. **Obtain written permission** from each agency in the "no" column. This is
   the only route that makes public redistribution durable, and it is worth
   starting for the sources the project depends on most.

None of these is required by the owner's current decision. Treat every `data/`
path except `japan/opengov`, `luxembourg/age`, `taiwan/wra`, and `turkey/izsu` as internal
research material that happens to be reachable, not as published data.

## Africa deployments prepared 2026-08

The nine African deployments added in August 2026 (Zimbabwe ZINWA, Namibia
NamWater, Mozambique HCB and ARA-Centro, Ghana Bui and VRA, Tunisia ONAGRI,
Morocco ABHT, South Africa Cape Town WCWSS) are **all `undeclared_review`**.
Under the owner's 2026-08-04 decision they collect on schedule here. Several of
them are overwrite-prone or current-snapshot sources, so pausing them loses
observations permanently - that is why they run rather than wait. Their
`licence_gate` in `config/windowed_sources.json` records that collection is
internal and that redistribution needs a separate human decision.

`burkinafaso/dgre` (added 2026-08-10) is the exception in mechanics but not
in licence: DGRE keeps its decadal notes online (permanent archive), so the
half-monthly workflow is a resilience copy rather than a race against
overwriting, and the source is deliberately not in the windowed-source
registry. Its terms are undeclared like the rest - see the table above.

## Owner decision 2026-09-28: CAMMESA (prohibited terms) collected here

`argentina/cammesa_hidro` is the first source in this repository whose terms are
not merely undeclared but explicitly **prohibit** reproduction, modification,
distribution or transmission without the provider's express authorisation
(CAMMESA, `https://cammesaweb.cammesa.com/politicas-de-acceso/`, checked
2026-09-28). The licence gate in `WINDOWED_SOURCE_POLICY.md` therefore stopped
for a human decision instead of relying on the 2026-08-04 decision.

The repository owner decided on 2026-09-28 to run it in this repository anyway,
stating that the PI (Prof. Ximing Cai) manages the permissions around the
repository's public exposure. The source is a rolling window of about 32 days,
so not collecting it would lose observations permanently. This decision covers
this source only; it does not extend to other new sources, and it is not
permission to republish CAMMESA data.

## Owner decision 2026-10-01: Costa Rica CENCE collected here

`costarica/cence_embalses` captures the reservoir-level charts of ICE/CENCE's
"Boletin Intra-Diario" page (Cachi, Arenal, Pirris, Reventazon). The page shows
only the current year, so each year's daily levels disappear when the chart
moves to the next year. Its footer reads "(c) ICE Todos los Derechos
Reservados" and grants no reuse permission (`restricted_use`, checked
2026-10-01). The repository owner decided on 2026-10-01 to collect it here "the
CAMMESA way", with the PI managing the repository's public exposure. This covers
this source only and is not permission to republish ICE data.

## Owner decision 2026-10-04: Jamaica NWC collected here

`jamaica/nwc_reservoirs` captures the "Dam & Reservoir Levels" page of the
National Water Commission (NWC), Jamaica: the latest weekly reading of Mona
Reservoir and Hermitage Dam (volume in million imperial gallons, percentage of
capacity, reading date). Each reading replaces the previous one, so readings not
captured are lost. NWC's copyright notice allows personal and non-commercial
reproduction with NWC named as the source and requires written permission for
commercial redistribution (`attribution_required_review`, checked 2026-10-04).
The repository owner decided on 2026-10-04 to collect it here, archived weekly,
with the PI managing the repository's public exposure. This covers this source
only and is not permission to republish NWC data.

## Owner decision 2026-10-14: Bolivia CNDC collected here

`bolivia/cndc_datos_hidrologicos` captures the JSON behind the daily
hydrological table of CNDC (Comite Nacional de Despacho de Carga), Bolivia's
power-system operator: per date, the flow, capacity and start- and end-of-day
volume of 29 reservoirs and ponds of the hydro systems. The endpoint serves
only the last 30 dates, so dates not captured are lost. The website footer
reads "(c) 2026 CNDC - Comite Nacional de Despacho de Carga de Bolivia. Todos
los derechos reservados." and grants no reuse permission (`restricted_use`,
checked 2026-10-14). The repository owner decided on 2026-10-14 to collect it
here, with the PI managing the repository's public exposure. This covers this
source only and is not permission to republish CNDC data.

## Owner decision 2026-10-15: Turkey KOSKİ collected here

`turkey/koski` captures the four "Baraj Değerleri" pages of KOSKİ (Konya Su ve
Kanalizasyon İdaresi), the water and sewerage administration of Konya: dated
readings of Altınapa, Bağbaşı, Bozkır and Afşar dams (gauge height, elevation,
volume, fill ratio). The Altınapa and Bağbaşı tables show only the last six
years, so each day an early date leaves the page and is lost unless captured.
KOSKİ publishes no reuse or redistribution terms and its footer reads
"© 2026 | www.koski.gov.tr Tüm Hakları Saklıdır" (all rights reserved)
(`undeclared_review`, checked 2026-09-08). The repository owner decided on
2026-10-15 to collect it here, with the PI managing the repository's public
exposure. This covers this source only and is not permission to republish
KOSKİ data.

## Owner decision 2026-12-01: Morocco Maa Dialna collected here

`morocco/maadialna` captures the dam situation published by the Ministry of
Equipment and Water on its Maa Dialna platform: the national figures, nine
basins and every dam of each basin (69 on 2026-11-30), read from the home
page's dam block and the `/ar/get-bassin` JSON behind its basin map. The page
shows one day and is overwritten, so days not captured are lost. The site
publishes no terms of use or reuse; no legal or terms page was found
(`undeclared_review`, checked 2026-12-01). The repository owner decided on
2026-12-01 to collect it here, with the PI managing the repository's public
exposure. This covers this source only and is not permission to republish
Maa Dialna data.

## Added 2026-11-27: İzmir İZSU (open licence)

`turkey/izsu` reads the dam water status API of İzmir Büyükşehir Belediyesi's
open-data portal (dataset "Barajların Doluluk Oranları", published by İZSU).
The portal's licence page reads "All materials under this site are licensed by
Izmir Metropolitan Municipality under CC BY 4.0 international license, unless
otherwise stated", allows copying, adapting and distributing, including
commercially, with attribution, and adds "Data providers do not guarantee the
continuity of data" (<https://acikveri.bizizmir.com/en/license>, checked
2026-11-27); the dataset's own licence field names that page. It is
`open_attribution`, so no owner decision of the kind recorded above was needed
for the licence. Like `burkinafaso/dgre` it is a permanent archive (the API
serves earlier years on request) and is deliberately not in the windowed-source
registry.

## Attribution required where publication is permitted

- Japan: "Source: MLIT Water Information System (Suimon-Suishitsu Database),
  republished by OpenGov.jp under CC BY 4.0."
- Taiwan: "Source: Water Resources Agency (WRA), Taiwan, Open Government Data
  License v1 (data.gov.tw)."
- Luxembourg: attribution not required under CC0; retained as good practice.
- İzmir: "Source: İzmir Büyükşehir Belediyesi Açık Veri Portalı / İZSU,
  CC BY 4.0 (https://acikveri.bizizmir.com/en/license)."

Last reviewed: 2026-12-01 (morocco/maadialna row and owner decision added; turkey/izsu row 2026-11-27; turkey/koski row and owner decision 2026-10-15;
bolivia/cndc_datos_hidrologicos 2026-10-14;
jamaica/nwc_reservoirs 2026-10-04; costarica/cence_embalses 2026-10-01; argentina/cammesa_hidro 2026-09-28; owner decision
of 2026-08-04 unchanged).
