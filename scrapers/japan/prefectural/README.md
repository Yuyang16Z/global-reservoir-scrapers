# Japan — prefectural dams (`servletBousaiTableStatus` family)

Eight prefectural river/flood-information systems run the same vendor platform and
answer an identical servlet call, so one scraper serves all of them.

| Prefecture | Dams | Prefecture | Dams |
|---|---:|---|---:|
| Niigata 新潟 | 20 | Oita 大分 | 10 |
| Yamagata 山形 | 17 | Aomori 青森 | 10 |
| Fukui 福井 | 13 | Tokushima 徳島 | 7 |
| Miyazaki 宮崎 | 13 | Nara 奈良 | 5 |

**94 dams, 84 of them absent from the existing MLIT/OpenGov delivery.** The other 10
are nationally managed dams that prefectural portals also display; for those this feed
still adds `water_level_m`, which the MLIT feed does not publish for any Japanese dam.

## Why this is scheduled hourly and cannot be backfilled

Retention is `current_snapshot`. Verified 2026-09-09:

- historical queries (`nw=0` with every `tm` format tried) return zero dam rows;
- the Wayback Machine holds **no** snapshot of this servlet for any of the eight
  sites — crawlers never reach it, because the table is loaded into a frame by JS.

There is no backfill path of any kind. Every observation not captured on schedule is
lost permanently, which is why the cadence is hourly rather than daily.

Nara has a gap from 2026-10-22 14:10 until this was fixed in December 2026: its site
stopped answering plain http and moved the same servlet to https, with a cipher suite
Python does not offer by default (`EXTRA_CIPHERS`). A prefecture that cannot be fetched
does not fail the run; it is a workflow warning and an `error` with the reason in
`runlog_latest.json`.

## Parsing notes (do not "simplify" these away)

- **Column order differs per prefecture** even though the servlet is shared.
  Oita is `貯水位|流入量|貯水量|貯水率|放流量`; Yamagata is
  `流入量|全放流量|貯水位|貯水量|貯水率`. Columns are therefore mapped **by header
  label**. A positional mapping silently writes 流入量 into `water_level_m`.
- **Timestamps come in three layouts**: `YYYY MM/DD HH:MM` per row, `MM/DD HH:MM`
  per row without the year, and a table-level `YYYY年MM月DD日HH時MM分 現在` caption.
- **Static design values share the table** and are excluded: 平常時最高貯水位,
  平常時最高水位, 洪水時最高水位, サーチャージ水位, 洪水貯留準備水位, 計画高水流量,
  洪水流入量, 洪水量, 常時満水位. They are reference values, never observations.
- **Storage is split into three columns, deliberately.** The sites use three different
  terms and the delivery schema forbids combining variables a source keeps separate:
  `貯水量` (unqualified) -> `storage_mcm`; `有効貯水量` (excludes dead storage) ->
  `effective_storage_mcm`; `総貯水量` (includes dead storage) -> `gross_storage_mcm`.
  Likewise `貯水率(利水容量)`, a percentage of USABLE capacity, is kept apart from a
  bare `貯水率` as `storage_pct_usable`. Merging them would yield one series that
  silently changes definition between prefectures — a consumer can combine these
  columns, but could never un-combine them. `source_header` retains the raw labels.
- Encoding is Shift_JIS.

## Licence

Not established. The dam subsites publish no terms and the parent prefectural portals
did not yield a machine-readable licence on 2026-09-09. Recorded as
`undeclared_review`. Deployment to this public repository was authorised by the project
owner on 2026-09-09 after the world-readable exposure was stated explicitly.
Attribution: prefectural river/flood information systems of Niigata, Yamagata, Fukui,
Miyazaki, Aomori, Oita, Tokushima and Nara Prefectures, Japan.

Source discovery: MLIT's official national dam-information link directory,
<https://www.mlit.go.jp/mizukokudo/mizsei/mizukokudo_mizsei_fr2_000008.html>.


## Known issue: values shifted by empty table cells (fixed 2026-09-10)

Until the commit that added this section, `cells()` discarded empty table cells and
the parser then read values by header position. Any blank cell therefore moved every
later value in that row one column to the left, with no error.

Confirmed effects in the pre-fix archive:

* **Every Miyazaki row.** Miyazaki's status column is always empty, so inflow was stored
  as `water_level_m`, outflow as `total_inflow_m3s`, and `total_outflow_m3s` stayed blank.
* **Sporadic rows at other sites whenever a value was missing** - for example a storage
  percentage stored as storage at an Oita dam, and inflow stored as effective storage
  at a Fukui dam (the 0.001 storage factor was applied to a flow).

Water level usually sits before the blank columns, so a level cross-check does not
reveal the shift. **Do not use `accumulated.csv` rows observed before this fix reached a
scheduled run.** The raw HTML is overwritten on every run, so those rows cannot be
re-parsed.

Regression check: re-parsing the eight latest raw pages with the fixed parser,
Yamagata, Aomori and Nara matched the archive cell for cell. At the other five sites
the cells that changed were inspected and are the shifted values described above.
