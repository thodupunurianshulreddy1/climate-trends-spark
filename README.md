# climate-trends-spark

**How much has France warmed since 1975?** This PySpark pipeline answers that from 2 million daily weather
observations. It reads 50 years of NOAA records from 127 French weather stations and builds bronze, silver
and gold **Delta Lake** tables, with data-quality checks between the layers. It is laid out like a **Microsoft
Fabric Lakehouse**: the same code runs on a laptop, in GitHub Actions and in a Fabric notebook.

![France: yearly temperature anomaly and hot days, 1975–2024](docs/france_warming.png)

## What the data says (1975–2024)

| Finding | Value |
|---|---|
| Median warming per station (least-squares trend, 83 stations with 40+ complete years) | **+0.38 °C per decade** |
| Stations that warmed | **82 of 83** (the one exception, Calvi, is flat at −0.04) |
| National anomaly trend (mean of station anomalies vs 1991–2020) | **+0.36 °C per decade** |
| Median change, 1975–84 → 2015–24 | **+1.7 °C** |
| Days ≥ 30 °C per station per year, 1975–84 → 2015–24 | **10.8 → 30.5** |
| Tropical nights (Tmin ≥ 20 °C), same decades | **4.2 → 10.3** |
| Frost days (Tmin < 0 °C), same decades | **35.9 → 30.2** |
| Warmest years | 2022 (+1.46), 2023 (+1.31), 2020, 2024, 2018 |
| Longest hot spell | 57 days in a row ≥ 30 °C at Marseille and Nîmes, from 5 July 2003 |

The decade comparisons use the same 83 stations in both decades, so a change in which stations report
does not show up as a change in climate.

## Architecture

```mermaid
flowchart LR
    S3[(NOAA GSOD<br/>AWS open data)] -->|download.py<br/>threaded, idempotent| RAW[Files/raw/gsod/year/station.csv]
    ISD[(isd-history.csv)] --> REF[Files/reference]
    RAW --> B[bronze_gsod_daily<br/>strings, partitioned by year]
    REF --> BS[bronze_stations]
    B --> SV[silver_daily_weather<br/>typed, metric, deduplicated]
    BS --> SS[silver_stations]
    SV --> Q{quality checks}
    Q -->|pass| G1[gold_station_year]
    G1 --> G2[gold_station_trend]
    G1 --> G3[gold_france_annual]
    SV --> G4[gold_hot_spells]
    Q -.->|every result| QL[quality_checks log]
    G2 & G3 & G4 --> PBI[Power BI]
```

| Layer | Table | Grain | What happens |
|---|---|---|---|
| Bronze | `bronze_gsod_daily` | file line | Raw CSV kept as strings, plus source file and ingest time. Nothing is lost, so silver can be rebuilt. |
| Bronze | `bronze_stations` | station | NOAA station list, column names made Delta-safe. |
| Silver | `silver_daily_weather` | station-day | °F → °C, inches → mm, knots → m/s; NOAA sentinels (9999.9, 999.9, 99.99) → NULL; impossible values nulled and flagged; precipitation flag `I` (not reported) → NULL, not 0; weather flags decoded; duplicates resolved by keeping the record built from the most observations. |
| Gold | `gold_station_year` | station-year | Mean/max/min temperature, hot days, tropical nights, frost days, coverage (leap years counted). |
| Gold | `gold_station_trend` | station | Least-squares warming rate in °C per decade, computed from aggregates in one distributed `groupBy`. |
| Gold | `gold_france_annual` | year | Each station is compared with its own 1991–2020 normal, then the anomalies are averaged. |
| Gold | `gold_hot_spells` | spell | 3+ consecutive days ≥ 30 °C, found with a gaps-and-islands window query. |

### Data quality

Every layer checks its output before writing, and every result is appended to a `quality_checks` Delta table.
A failed check stops the run, so bad data never reaches gold.

- **Silver:** unique `(station, date)`; every date parses; ≤ 0.1 % temperatures outside −40…50 °C; ≤ 0.5 % days with Tmax < Tmin; ≤ 5 % days without a mean temperature
- **Gold:** unique `(station, year)`; coverage ≤ 100 %; no warming rate above 2 °C per decade; ≥ 10 stations behind every national year

On the full run every check passes, across 1,952,336 rows.

**Rules for using a year or a station:**

- A station-year counts only when **≥ 90 %** of its days were reported.
- A station gets a trend only with **≥ 40** such years.
- A station joins the national curve only with **≥ 24** years in the 1991–2020 baseline.

## Run it

**Locally** (Python 3.10+ and Java 17+):

```bash
pip install -e ".[local,dev]" matplotlib
make test   # 19 tests, including an end-to-end run on synthetic data with a known 0.30 °C/decade trend
make run    # downloads ~440 MB on the first run, then builds every layer (about 3 minutes on 2 cores)
make chart  # redraws docs/france_warming.png from exports/
```

Steps can be run on their own, e.g. `python -m climate.pipeline silver gold`. Tables are written under
`./lakehouse/Tables`, and CSV exports for Power BI go to `./exports`.

**In Microsoft Fabric:**

1. Import [`notebooks/fabric/climate_pipeline.ipynb`](notebooks/fabric/climate_pipeline.ipynb) and attach a
   Lakehouse as its default.
2. Run all cells. The notebook installs this package from GitHub and points Python at `/lakehouse/default`
   and Spark at the lakehouse's relative `Files/` and `Tables/` paths.
3. The gold tables then appear in the Lakehouse, its SQL endpoint, and Power BI (Direct Lake).

The code reuses the notebook's Spark session and avoids Spark 4-only APIs, so it runs on the Fabric 1.3
runtime (Spark 3.5).

**In GitHub Actions:**

- `ci.yml` runs lint and tests on every push.
- `full-run.yml` is started by hand. It downloads the real data, builds every layer, and attaches the gold
  CSVs and the chart to the run.

## Repository layout

```
src/climate/
  config.py      paths (Fabric-style Files/ and Tables/), thresholds, period
  spark.py       session (reuses Fabric's, or starts local Spark with Delta), Delta read/write
  download.py    station selection from isd-history, parallel download, skips files already present
  bronze.py      raw → Delta
  silver.py      cleaning, units, sentinels, dedup, checks
  gold.py        station-year, trends, national anomalies, hot spells, checks
  quality.py     check helpers, check log, fail-fast
  pipeline.py    CLI: download | bronze | silver | gold | export | all
notebooks/fabric/ Fabric notebook
scripts/          README chart
powerbi/          report build notes
tests/            unit tests per layer + end-to-end test on synthetic data
```

## Limitations

- **The data is not homogenised.** GSOD comes from airport and synoptic stations. A move or instrument
  change can shift a station's record. Météo-France's homogenised series are the reference for official
  numbers; this project is about the engineering.
- **Missing days end a hot spell.** A spell with a gap in the data is split in two, so spell lengths are
  conservative.
- **The station list is NOAA's,** filtered to metropolitan France with records spanning 1975–2024.
- **2025 is excluded** because NOAA's files for it were still incomplete when this was built.

Data: NOAA Global Surface Summary of the Day (GSOD), via the
[NOAA Open Data Dissemination program on AWS](https://registry.opendata.aws/noaa-gsod/).

License: MIT.
