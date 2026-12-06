# Data profiling / Профилирование данных

Results of `jobs/explore_raw.py` on raw NYC TLC yellow taxi data (January–March 2024) and the cleaning rules derived from them.

Результаты `jobs/explore_raw.py` по сырым данным жёлтого такси NYC (январь–март 2024) и правила очистки, выведенные из них.

[← Back to README / Назад к README](../README.md)

---

## 1. Volume / Объём

| File / Файл | Rows / Строк |
|---|---|
| `yellow_tripdata_2024-01.parquet` | 2,964,624 |
| `yellow_tripdata_2024-02.parquet` | 3,007,526 |
| `yellow_tripdata_2024-03.parquet` | 3,582,628 |
| **Total / Итого** | **9,554,778** |
| `taxi_zone_lookup.csv` | 265 |

19 columns / колонок: `VendorID`, `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `passenger_count`, `trip_distance`, `RatecodeID`, `store_and_fwd_flag`, `PULocationID`, `DOLocationID`, `payment_type`, `fare_amount`, `extra`, `mta_tax`, `tip_amount`, `tolls_amount`, `improvement_surcharge`, `total_amount`, `congestion_surcharge`, `Airport_fee`.

Spark read the 3 files as **4 partitions**: January and February — one each, March (the largest file) was split into two. Splitting is done by bytes, but reading happens by Parquet row groups (1,048,576 rows each), so one March partition contains exactly 2,097,152 rows.

Spark прочитал 3 файла как **4 партиции**: январь и февраль — по одной, март (самый большой файл) разделён на две. Деление идёт по байтам, а чтение — целыми row group'ами Parquet (по 1 048 576 строк), поэтому в одной из мартовских партиций ровно 2 097 152 строки.

## 2. Date range / Диапазон дат

Expected / ожидалось: `2024-01-01 … 2024-03-31`. Actual / фактически: `2002-12-31 22:17:10 … 2024-04-01 00:34:55`.

| Pickup month / Месяц посадки | Trips / Поездок | Comment / Комментарий |
|---|---|---|
| 2002-12 | 4 | broken taximeter clock / сбой часов |
| 2008-12 | 1 | broken taximeter clock / сбой часов |
| 2009-01 | 4 | broken taximeter clock / сбой часов |
| 2023-12 | 10 | month boundary / граница месяцев |
| 2024-01 | 2,964,617 | ✅ |
| 2024-02 | 3,007,533 | ✅ |
| 2024-03 | 3,582,607 | ✅ |
| 2024-04 | 2 | month boundary / граница месяцев |

The file month does not always match the trip month (January file: 2,964,624 rows, January trips: 2,964,617), so filtering must be done by `pickup_datetime`, not by source file.

Месяц файла не всегда совпадает с месяцем поездки (в январском файле 2 964 624 строки, январских поездок — 2 964 617), поэтому фильтровать нужно по `pickup_datetime`, а не по исходному файлу.

## 3. NULL values / Пропуски

| Column / Колонка | NULL |
|---|---|
| `passenger_count` | 751,962 |
| `RatecodeID` | 751,962 |
| `store_and_fwd_flag` | 751,962 |
| `congestion_surcharge` | 751,962 |
| `Airport_fee` | 751,962 |
| other 14 columns / остальные 14 колонок | 0 |

The same count in 5 columns means the same rows. All of them have `payment_type = 0`:

Одинаковое число в 5 колонках означает одни и те же строки. У всех `payment_type = 0`:

| VendorID | payment_type | Rows / Строк |
|---|---|---|
| 2 | 0 | 542,016 |
| 1 | 0 | 209,226 |
| 6 | 0 | 720 |
| **Total / Итого** | | **751,962 (7.9%)** |

`payment_type = 0` is **Flex Fare** — a trip booked via app at a fixed upfront price. Meter-related fields are not recorded for such trips. Decision: **keep the rows** and add the flag `is_flex_fare`; do not fill `passenger_count` with invented values.

`payment_type = 0` — это **Flex Fare**: поездка, заказанная через приложение по заранее известной фиксированной цене. Поля, связанные с таксометром, для таких поездок не заполняются. Решение: **оставить строки** и добавить флаг `is_flex_fare`; не заполнять `passenger_count` выдуманными значениями.

## 4. Anomalies / Аномалии

Base / база: 9,554,778 rows.

| Check / Проверка | Rows / Строк | % | Likely cause / Вероятная причина |
|---|---|---|---|
| `trip_distance <= 0` | 215,764 | 2.26% | cancelled trips, GPS issues, Flex Fare / отмены, сбой GPS, Flex Fare |
| `trip_distance > 100` | 252 | 0.003% | meter error / ошибка счётчика |
| `fare_amount < 0` | 136,567 | 1.43% | refunds, corrections / возвраты, корректировки |
| `total_amount < 0` | 115,895 | 1.21% | refunds, corrections / возвраты, корректировки |
| `tip_amount < 0` | 330 | 0.003% | input error / ошибка ввода |
| `passenger_count = 0` | 105,931 | 1.11% | not entered by driver / не введено водителем |
| `dropoff <= pickup` | 2,801 | 0.03% | clock error / сбой времени |
| duration > 6 h / длительность > 6 ч | 5,435 | 0.06% | meter left running / забытый счётчик |

`fare_amount < 0` (136K) is larger than `total_amount < 0` (116K): ~20K rows have a negative fare but a non-negative total — further evidence that negative rows are service corrections, not real trips.

`fare_amount < 0` (136 тыс.) больше, чем `total_amount < 0` (116 тыс.): у ~20 тыс. строк тариф отрицательный, а итог — нет. Ещё одно подтверждение, что отрицательные строки — служебные корректировки, а не настоящие поездки.

## 5. Distributions / Распределения

| summary | trip_distance | fare_amount | tip_amount | total_amount | passenger_count |
|---|---|---|---|---|---|
| count | 9,554,778 | 9,554,778 | 9,554,778 | 9,554,778 | 8,802,816 |
| min | 0.0 | -999.0 | -300.0 | -1000.0 | 0 |
| 25% | 1.0 | 8.6 | 0.0 | 15.47 | 1 |
| 50% | 1.7 | 12.8 | 2.65 | 20.2 | 1 |
| 75% | 3.19 | 20.5 | 4.12 | 28.93 | 1 |
| max | 312,722.3 | 9,792.0 | 999.99 | 9,792.0 | 9 |

- A typical trip (median): **1.7 miles, $12.80 fare, $20.20 total**. Типичная поездка (медиана): **1,7 мили, тариф $12,80, итого $20,20**.
- `-999`, `999.99` look like placeholder / fat-finger values. `-999`, `999.99` похожи на заглушки и ошибки ввода.
- `passenger_count` count = 9,554,778 − 751,962 NULL = 8,802,816 ✓

Expensive trips / Дорогие поездки:

| Threshold / Порог | Trips / Поездок |
|---|---|
| `fare_amount > 200` | 3,145 — plausible (airports, out of state) / реальные дальние поездки |
| `fare_amount > 500` | 117 — outliers / выбросы |
| `fare_amount > 1000` | 8 — errors / ошибки |

Between $200 and $500 the count drops from 3,145 to 117 — the threshold is set at **$500**.

Между $200 и $500 число поездок падает с 3 145 до 117 — порог выбран на **$500**.

## 6. Cleaning rules / Правила очистки

**Drop rows / Удаляем строки** (thresholds in `config.py` / пороги в `config.py`):

| # | Keep only / Оставляем только |
|---|---|
| 1 | `2024-01-01 <= pickup_datetime < 2024-04-01` |
| 2 | `dropoff_datetime > pickup_datetime` |
| 3 | duration ≤ 6 hours / длительность ≤ 6 часов |
| 4 | `fare_amount >= 0`, `total_amount >= 0`, `tip_amount >= 0` |
| 5 | `fare_amount <= 500` |
| 6 | `trip_distance <= 100` |

**Keep and transform / Оставляем и преобразуем:**

| # | Case / Случай | Action / Действие |
|---|---|---|
| 7 | `trip_distance = 0` | flag `has_distance = false` |
| 8 | `passenger_count = 0` | set to NULL ("unknown") / заменить на NULL |
| 9 | `payment_type = 0` | flag `is_flex_fare = true` |

Rule 4 depends on the purpose: for trip analytics negative amounts are noise, but for financial reporting refunds must be kept to net out revenue.

Правило 4 зависит от цели: для анализа поездок отрицательные суммы — шум, а для финансовой отчётности возвраты нужно оставить, чтобы они вычитались из выручки.

## 7. Result / Результат

| Month / Месяц | raw (by pickup) | silver | Removed / Удалено |
|---|---|---|---|
| 2024-01 | 2,964,617 | 2,924,333 | 40,284 (1.36%) |
| 2024-02 | 3,007,533 | 2,964,172 | 43,361 (1.44%) |
| 2024-03 | 3,582,607 | 3,520,826 | 61,781 (1.72%) |
| out of period / вне периода | 21 | 0 | 21 |
| **Total / Итого** | **9,554,778** | **9,409,331** | **145,447 (1.52%)** |

The share of removed rows is similar across months — garbage is distributed evenly, no month is affected disproportionately.

Доля удалённых строк по месяцам примерно одинаковая — мусор распределён равномерно, ни один месяц не пострадал непропорционально.
