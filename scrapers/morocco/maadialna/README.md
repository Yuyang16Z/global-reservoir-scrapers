# morocco/maadialna - Maa Dialna dam situation (Morocco, national)

**Source:** the "حالة السدود في المغرب" (state of Morocco's dams) block of <https://www.maadialna.ma/ar>, the water
platform of the Ministry of Equipment and Water, and the JSON its basin map loads, <https://www.maadialna.ma/ar/get-bassin>.

**What is captured:** for the day the page prints ("إلى غاية يوم الإثنين 30 نونبر 2026"):
- nationally: fill ratio (%), the fill ratio on the same day a year earlier, storage and total capacity (million m³);
- per basin (nine on 2026-11-30): fill ratio, last year's fill ratio, storage, number of dams listed;
- per dam (69 on 2026-11-30): fill ratio, last year's fill ratio (blank where the site prints "—"), storage
  (million m³) and the site's up/down arrow.

Numbers are kept as printed, without the % sign and the space used as a thousands separator. Dam and basin names
are kept in Arabic as published. Nothing is derived (no capacity per dam).

**Retention:** `current_snapshot`. The page and the JSON show one day and are overwritten; the day's PDF and PNG sit
under a dated path that answers 404 once the next day is posted. Those two files are images without text, so they
are not stored; their URLs are recorded. This source covers the nine Souss-Massa dams of the dormant
`morocco/abhsm` and the dams of `morocco/abht`, with fewer variables than those bulletins.

**Schedule:** 13:47 and 22:47 Africa/Casablanca (12:47 and 21:47 UTC).

**Storage:** each capture keeps the page from the dam block and the get-bassin JSON, gzipped together, under
`raw/<year>/<date>_<capturedUTC>__<hash12>.json.gz`, once per distinct content of the parsed figures.
`timeseries/morocco_maadialna_{dams,basins,national}.csv` and `..._revisions.csv` are rebuilt from the stored
captures on every run. A capture whose page and JSON disagree on the basin figures, or whose date cannot be read, is
stored and listed in the run log but adds no rows, so the JSON is never given a date it may not belong to.
HTTP 403/412/429 stops the run.

**Licence:** the site publishes no terms of use or reuse (none found on 2026-12-01): `undeclared_review`.
Collected here by the owner's decision of 2026-12-01; see `DATA_LICENCE_NOTICE.md`. Presence in this repository is not
permission to republish.
