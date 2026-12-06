<p align="center">
  <img src="docs/images/banner.svg" alt="NYC Taxi Pipeline on Apache Spark" width="100%">
</p>

# NYC Taxi Pipeline on Apache Spark

<p>
  <img src="https://img.shields.io/badge/Apache%20Spark-4.0-E25A1C?logo=apachespark&logoColor=white" alt="Apache Spark">
  <img src="https://img.shields.io/badge/PySpark-Spark%20Connect-3776AB?logo=python&logoColor=white" alt="PySpark">
  <img src="https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white" alt="Docker">
  <img src="https://img.shields.io/badge/Format-Parquet-50ABF1" alt="Parquet">
  <img src="https://img.shields.io/badge/Data-NYC%20TLC%20Q1%202024-FACC15" alt="NYC TLC">
</p>

Batch data pipeline on **Apache Spark 4** (PySpark, Spark Connect, Docker) that turns **9.5 million** raw NYC yellow taxi trips (Q1 2024) into clean, analytics-ready marts — following the **medallion architecture** (raw → silver → gold).

Пакетный пайплайн на **Apache Spark 4** (PySpark, Spark Connect, Docker), который превращает **9,5 млн** сырых поездок жёлтого такси Нью-Йорка (I квартал 2024) в очищенные витрины, готовые для аналитики, — по **medallion-архитектуре** (raw → silver → gold).

This is my first Spark project: the goal was not only to build the pipeline, but to understand *how Spark executes it* — jobs, stages, shuffles, joins, memory — and to measure the effect of common optimizations on real data.

Это мой первый проект на Spark: цель была не только построить пайплайн, но и разобраться, *как Spark его выполняет* — job'ы, stage'ы, shuffle, join'ы, память, — и измерить эффект типовых оптимизаций на реальных данных.

---

## 🏗️ Architecture / Архитектура

```mermaid
flowchart LR
    SRC[NYC TLC open data<br/>Parquet + CSV] -->|download_data| RAW[(raw<br/>3 parquet files<br/>+ zones lookup)]
    RAW -->|clean_trips| SILVER[(silver<br/>cleaned trips<br/>partitioned by month)]
    SILVER -->|build_gold| GOLD[(gold<br/>4 marts)]
    RAW -. zones lookup<br/>broadcast join .-> GOLD
    GOLD -->|analyze_gold| INSIGHTS[Key insights]
```

**Cluster / Кластер** — Docker Compose, Spark standalone mode:

```mermaid
flowchart LR
    CLIENT[Python client<br/>PyCharm] -->|Spark Connect<br/>gRPC :15002| DRIVER[spark-connect<br/>driver]
    DRIVER --> MASTER[spark-master]
    MASTER --> W1[spark-worker-1<br/>2 cores / 1.5 GB]
    MASTER --> W2[spark-worker-2<br/>2 cores / 1.5 GB]
```

- **Spark Connect** — the Python client only sends query plans; the driver runs in a container next to the cluster, so no Java is needed on the client machine.
- Resources are intentionally small (4 cores, ~3 GB for executors) — the limits of a modest dev machine.

---

- **Spark Connect** — Python-клиент только отправляет планы запросов; driver работает в контейнере рядом с кластером, поэтому Java на клиентской машине не нужна.
- Ресурсы намеренно небольшие (4 ядра, ~3 ГБ на executor'ы) — как у обычного рабочего компьютера.

## 🧰 Tech stack / Стек

| Area / Область | Tools / Инструменты |
|---|---|
| Processing / Обработка | Apache Spark 4.0 (PySpark, Spark SQL, Spark Connect) |
| Infrastructure / Инфраструктура | Docker Compose — 1 master, 2 workers, Spark Connect server |
| Storage / Хранение | Parquet (snappy), partitioned by month / партиции по месяцам |
| Language / Язык | Python 3 |

## 📦 Dataset / Данные

[NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) — yellow taxi trips for **January–March 2024**:

- 3 monthly Parquet files, **9,554,778 trips**, 19 columns (timestamps, pickup/dropoff zones, distance, fares, tips, payment type)
- `taxi_zone_lookup.csv` — 265 NYC taxi zones (used for the join)

Data is **not stored in the repository** — it is downloaded by a script.

---

Поездки жёлтого такси за **январь–март 2024**:

- 3 помесячных Parquet-файла, **9 554 778 поездок**, 19 колонок (время, районы посадки и высадки, дистанция, тарифы, чаевые, тип оплаты)
- `taxi_zone_lookup.csv` — справочник из 265 районов (для join'а)

Данные **не хранятся в репозитории** — их скачивает скрипт.

## 📁 Project structure / Структура проекта

```
├── docker-compose.yml        # Spark cluster: master, 2 workers, Spark Connect
├── config.py                 # paths, URLs, schemas, cleaning thresholds / пути, схемы, пороги очистки
├── requirements.txt
├── common/
│   ├── spark_session.py      # SparkSession via Spark Connect (+ progress)
│   ├── progress.py           # console progress handler / прогресс в консоли
│   └── readers.py            # reading silver trips and zones / чтение данных
├── scripts/
│   └── download_data.py      # download raw data / скачивание данных
├── jobs/
│   ├── explore_raw.py        # step 2: data profiling / профилирование
│   ├── clean_trips.py        # step 3: raw → silver
│   ├── build_gold.py         # step 4: silver → gold
│   ├── analyze_gold.py       # key insights / ключевые выводы
│   └── experiments.py        # step 5: performance experiments / эксперименты
└── docs/
    ├── data_profiling.md     # profiling results and cleaning rules / результаты профилирования
    └── images/
```

## 🚀 How to run / Как запустить

Requirements / Требования: **Docker Desktop**, **Python 3.11+**.

```bash
git clone https://github.com/batyrbekov-askar/nyc-taxi-spark.git
cd nyc-taxi-spark

python -m venv .venv
.venv\Scripts\activate            # Windows  (Linux/macOS: source .venv/bin/activate)
pip install -r requirements.txt

docker compose up -d              # start the Spark cluster / запуск кластера
python -m scripts.download_data   # ~160 MB of raw data / сырые данные

python -m jobs.explore_raw        # data profiling / профилирование
python -m jobs.clean_trips        # raw → silver
python -m jobs.build_gold         # silver → gold
python -m jobs.analyze_gold       # key insights / выводы
python -m jobs.experiments        # performance experiments / эксперименты
```

Spark UI: master — http://localhost:8080, application — http://localhost:4041

---

## 🔎 Step 1. Data profiling / Профилирование данных

Before cleaning anything, the raw data was profiled: schema, row counts, date range, NULLs, anomalies and distributions.

Прежде чем что-то чистить, сырые данные были изучены: схема, объём, диапазон дат, пропуски, аномалии и распределения.

- **Garbage dates:** trips from 2002, 2008, 2009, late December 2023 and April 2024 inside Q1 files — 21 rows (broken taximeter clocks and month boundaries). The file month does not always match the trip month, so filtering is done by the trip timestamp itself.
- **751,962 rows (7.9%) with NULLs in exactly the same 5 columns.** All of them have `payment_type = 0` — **Flex Fare** trips (fixed price booked via app). Not an error, but a separate business category — kept and flagged instead of deleted.
- **Anomalies:** negative fares and totals (refunds and corrections), zero or absurd distances (max 312,722 miles), trips longer than 6 hours, dropoff before pickup, negative tips, fares up to $9,792.

---

- **Мусорные даты:** поездки 2002, 2008, 2009 годов, конца декабря 2023 и апреля 2024 внутри файлов за I квартал — 21 строка (сбой часов таксометров и границы месяцев). Месяц файла не всегда совпадает с месяцем поездки, поэтому фильтрация идёт по времени самой поездки.
- **751 962 строки (7,9%) с NULL ровно в одних и тех же 5 колонках.** У всех `payment_type = 0` — это поездки **Flex Fare** (фиксированная цена при заказе через приложение). Не ошибка, а отдельная бизнес-категория — строки оставлены и помечены флагом, а не удалены.
- **Аномалии:** отрицательные тарифы и суммы (возвраты и корректировки), нулевые и нереальные дистанции (максимум 312 722 мили), поездки дольше 6 часов, высадка раньше посадки, отрицательные чаевые, тарифы до $9 792.

Details / Подробности: [docs/data_profiling.md](docs/data_profiling.md)

## 🧹 Step 2. Cleaning: raw → silver / Очистка

| Rule / Правило | Action / Действие |
|---|---|
| Pickup within `[2024-01-01, 2024-04-01)`<br>Посадка в периоде | drop the rest / остальное удалить |
| Dropoff after pickup, duration ≤ 6 h<br>Высадка позже посадки, не дольше 6 ч | drop the rest / остальное удалить |
| `fare_amount`, `total_amount`, `tip_amount` ≥ 0 | drop negatives / удалить отрицательные |
| `fare_amount` ≤ $500, `trip_distance` ≤ 100 miles | drop outliers / удалить выбросы |
| `trip_distance = 0` | keep, flag `has_distance` / оставить с флагом |
| `passenger_count = 0` | keep, set NULL ("unknown") / заменить на NULL |
| `payment_type = 0` | keep, flag `is_flex_fare` / оставить с флагом |

**Result:** 9,554,778 → **9,409,331 trips** (145,447 removed, **1.52%**), evenly across months (1.4–1.7%). Written as Parquet **partitioned by month**, one file per month (`repartition` before `partitionBy` to avoid the small files problem). Thresholds were chosen from the actual data distributions, not guessed.

**Результат:** 9 554 778 → **9 409 331 поездка** (удалено 145 447, **1,52%**), равномерно по месяцам (1,4–1,7%). Данные записаны в Parquet **с партиционированием по месяцам**, по одному файлу на месяц (`repartition` перед `partitionBy`, чтобы избежать проблемы маленьких файлов). Пороги выбраны по реальным распределениям данных, а не наугад.

## 🥇 Step 3. Gold marts / Витрины

| Mart / Витрина | Question / Вопрос | Rows / Строк |
|---|---|---|
| `daily_summary` | How do trips and revenue change day by day?<br>Как меняются поездки и выручка по дням? | 91 |
| `hourly_demand` | When is demand highest (day of week × hour)?<br>Когда спрос максимальный (день недели × час)? | 168 |
| `zone_stats` | Which zones are the most popular and profitable?<br>Какие районы самые популярные и прибыльные? | 261 |
| `tips_by_hour` | How much and when do card passengers tip?<br>Сколько и когда оставляют чаевые? | 24 |

- Zones are enriched via a **broadcast join** with the 265-row lookup table.
- Money is stored as `decimal`, not `double` — exact values, as in a DWH.
- Tip percentage is computed as **ratio of sums** (`sum(tip) / sum(fare)`), not as average of ratios — the latter was distorted by a few trips with tiny fares and huge tips and showed a false peak at 13:00.

---

- Районы присоединяются через **broadcast join** со справочником на 265 строк.
- Деньги хранятся в `decimal`, а не в `double` — точные значения, как в DWH.
- Процент чаевых считается как **отношение сумм** (`sum(tip) / sum(fare)`), а не как среднее от отношений: второе искажалось несколькими поездками с крошечным тарифом и огромными чаевыми и давало ложный пик в 13:00.

---

## 💡 Key insights / Ключевые выводы

<p align="center">
  <img src="docs/images/revenue_top_zones.svg" alt="Top zones by revenue" width="85%">
</p>

1. **Airports drive revenue.** JFK and LaGuardia account for only **7.4% of trips**, but bring **$52.6M** — more than the three top-revenue Manhattan zones combined ($28.6M). Average check: $81 (JFK) and $67 (LGA) vs $20–28 in Manhattan.<br>
   **Аэропорты приносят больше всего денег.** На JFK и LaGuardia приходится всего **7,4% поездок**, но **$52,6 млн** выручки — больше, чем у трёх самых прибыльных районов Манхэттена вместе ($28,6 млн). Средний чек: $81 (JFK) и $67 (LGA) против $20–28 на Манхэттене.

<p align="center">
  <img src="docs/images/trips_by_weekday.svg" alt="Trips by day of week" width="85%">
</p>

2. **Demand grows towards the end of the week.** Thursday is the busiest day — **36% more trips than Monday**. Q1 2024 contains exactly 13 of each weekday, so the comparison is fair.<br>
   **Спрос растёт к концу недели.** Четверг — самый загруженный день: на **36% больше поездок, чем в понедельник**. В I квартале 2024 каждый день недели встречается ровно 13 раз, так что сравнение честное.

3. **Evening rush is the peak.** The busiest hour is **18:00** (681K trips over the quarter); the top-5 hours are all between 15:00 and 19:00.<br>
   **Пик — вечерний час пик.** Самый загруженный час — **18:00** (681 тыс. поездок за квартал); все 5 самых загруженных часов — с 15:00 до 19:00.

4. **A snowstorm is visible in the data.** **February 13, 2024** is the quietest weekday of the quarter (68K trips vs ~90–130K on usual weekdays) — the first major snowstorm in NYC in two years; schools switched to remote learning.<br>
   **Снегопад виден в данных.** **13 февраля 2024** — самый тихий будний день квартала (68 тыс. поездок против обычных ~90–130 тыс.): первый сильный снегопад в Нью-Йорке за два года, школы перешли на удалёнку.

5. **Evening passengers tip the most:** ~24% of the fare, and 96% of card payments include a tip. Early-morning trips (4–6 AM, mostly airport runs) have the lowest tip rate (~18%), although the largest tips in dollars.<br>
   **Вечерние пассажиры самые щедрые:** ~24% от тарифа, чаевые есть в 96% оплат картой. У ранних утренних поездок (4–6 утра, в основном в аэропорты) процент самый низкий (~18%), хотя в долларах чаевые самые большие.

6. **A typical trip** (median): 1.7 miles, $12.80 fare, $20.20 total, 1 passenger.<br>
   **Типичная поездка** (медиана): 1,7 мили, тариф $12,80, итого $20,20, 1 пассажир.

---

## ⚡ Performance experiments / Эксперименты с производительностью

<p align="center">
  <img src="docs/images/experiments.svg" alt="Performance experiments" width="85%">
</p>

Each query was executed 3 times with the `noop` sink (full execution without writing output); the best time is reported.

Каждый запрос выполнялся 3 раза с форматом `noop` (полное выполнение без записи результата); в таблице — лучшее время.

| Experiment / Эксперимент | Variant A | Variant B | Result / Результат |
|---|---|---|---|
| Join 9.4M trips × 265 zones | broadcast hash join: **0.83 s** | sort-merge join: 2.13 s | Broadcast **2.6× faster** |
| 4 aggregations on the same data<br>4 агрегации по одним данным | no cache: 1.46 s | cache: **1.18 s** | ~20% faster |
| `groupBy` by zone / по районам | AQE on: **0.30 s** | AQE off: 0.91 s | AQE **3× faster** |

**Broadcast vs sort-merge join.** With broadcast, the lookup table is copied to every executor and the join runs locally — no shuffle of the trips. Sort-merge join required shuffling **all 9.4M trips (63.5 MB, half of it over the network)**, sorting them, and **spilling 128 MB to disk** because execution memory was not enough.

**Broadcast против sort-merge.** При broadcast справочник копируется на каждый executor, и join выполняется локально — без shuffle поездок. Sort-merge join потребовал перемешать **все 9,4 млн поездок (63,5 МБ, половина — по сети)**, отсортировать их и **сбросить 128 МБ на диск (spill)** из-за нехватки execution memory.

**Cache.** The gain is modest because Parquet is already efficient (only 7 of 26 columns are read, data is compressed). Cached data took **256 MB in memory** — more than the whole silver layer on disk (210 MB, all columns), because cached data is stored uncompressed. Caching pays off when recomputation is expensive (joins, slow sources), not for cheap scans.

**Cache.** Выигрыш скромный, потому что Parquet и так эффективен (читаются только 7 из 26 колонок, данные сжаты). Кэш занял **256 МБ в памяти** — больше, чем весь silver на диске (210 МБ, все колонки), потому что в памяти данные хранятся несжатыми. Кэш оправдан, когда пересчёт дорогой (join'ы, медленные источники), а не для дешёвого чтения.

**AQE.** Without AQE, the aggregation after a shuffle always runs `spark.sql.shuffle.partitions = 200` tasks, almost all of them empty. AQE coalesced them into one — task overhead disappeared.

**AQE.** Без AQE агрегация после shuffle всегда запускает `spark.sql.shuffle.partitions = 200` задач, почти все пустые. AQE склеил их в одну — накладные расходы на задачи исчезли.

<!-- Spark UI screenshots / Скриншоты Spark UI: put PNG files into docs/images/ and uncomment
<p align="center">
  <img src="docs/images/broadcast_join_plan.png" alt="Broadcast hash join" width="45%">
  <img src="docs/images/sort_merge_join_plan.png" alt="Sort-merge join with shuffle and spill" width="45%">
</p>
-->

---

## 🎓 What I learned / Чему я научился

- How Spark executes code: lazy transformations vs actions, **job → stage → task**, and where shuffles come from.
- How to read **physical plans** in Spark UI: `Exchange`, `BroadcastHashJoin`, `SortMergeJoin`, `AQEShuffleRead`, partial and final aggregation.
- Parquet in practice: column pruning (`ReadSchema`), row groups, partition pruning, counts from metadata.
- Data quality work: profiling first, data-driven thresholds, flagging business cases instead of deleting them.
- Metric pitfalls: average of ratios vs ratio of sums, `double` vs `decimal` for money.

---

- Как Spark выполняет код: ленивые трансформации и действия, **job → stage → task**, откуда берутся shuffle.
- Как читать **физические планы** в Spark UI: `Exchange`, `BroadcastHashJoin`, `SortMergeJoin`, `AQEShuffleRead`, частичная и финальная агрегация.
- Parquet на практике: чтение только нужных колонок (`ReadSchema`), row groups, partition pruning, подсчёт строк по метаданным.
- Работа с качеством данных: сначала профилирование, пороги по реальным данным, пометка бизнес-случаев флагами вместо удаления.
- Ловушки метрик: среднее от отношений против отношения сумм, `double` против `decimal` для денег.

## 🔭 Next steps / Дальнейшие шаги

- Orchestrate the pipeline with **Apache Airflow** / оркестрация пайплайна в **Apache Airflow**
- Store tables in **Apache Iceberg** (MERGE, time travel) on S3-compatible **MinIO** / таблицы в **Iceberg** на S3-совместимом **MinIO**
- Data quality tests and unit tests for transformations / тесты качества данных и unit-тесты трансформаций
- Load gold marts into **ClickHouse** for BI dashboards / загрузка витрин в **ClickHouse** для BI-дашбордов
