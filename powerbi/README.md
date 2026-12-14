# Power BI report

**Data source.** The report reads the four gold tables:

- **In Fabric:** open the Lakehouse, choose **New semantic model**, and select the `gold_*` tables (Direct Lake, no import).
- **Anywhere else:** load the CSVs that `python -m climate.pipeline export` writes to `exports/`.

**Model.** One dimension (station) and three facts:

| Table | Role | Key |
|---|---|---|
| `gold_station_trend` | station dimension + trend measures | `station_id` |
| `gold_station_year` | fact, station × year | `station_id`, `year` |
| `gold_hot_spells` | fact, one row per spell | `station_id`, `year` |
| `gold_france_annual` | national series, one row per year | `year` |

**Relationships.** Link `gold_station_trend[station_id]` to the `station_id` column of the two station facts
(one-to-many, single direction). Add a small `Year` table (`GENERATESERIES(1975, 2024)`) and relate it to
every `year` column so one slicer filters all pages.

**Measures:**

```DAX
Warming °C/decade (median) = MEDIAN ( gold_station_trend[warming_c_per_decade] )
Hot days per station = AVERAGE ( gold_station_year[hot_days] )
Tropical nights per station = AVERAGE ( gold_station_year[tropical_nights] )
Hot spells = COUNTROWS ( gold_hot_spells )
Longest spell (days) = MAX ( gold_hot_spells[days] )
National anomaly °C = AVERAGE ( gold_france_annual[mean_anomaly_c] )
```

**Pages:**

1. **Overview.** Cards for median warming, 2015–24 vs 1975–84 change, and the warmest year. An anomaly column
   chart by year, with a diverging blue/red colour by sign.
2. **Map.** Station bubbles at latitude/longitude from `gold_station_trend`, coloured by
   `warming_c_per_decade`. The tooltip shows station name, valid years and decade change.
3. **Extremes.** Hot days and tropical nights per year (line charts), plus a table of the 20 longest hot spells.
