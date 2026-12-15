# Post-Soviet World 3

ДЗ-3 продолжает пайплайн ДЗ-2: World Bank API → STG → ODS → DDS → аналитическая витрина → Apache Superset.

## Аналитический результат

Потребитель — аналитик социально-экономического развития стран бывшего СССР.

Результат отвечает на вопросы:

1. Как меняются население, ВВП на душу и ожидаемая продолжительность жизни?
2. Какие страны отличаются по этим показателям в выбранном году?
3. Каковы совокупные показатели региона или выбранной группы стран?

`dm.post_soviet_development` — физическая dbt-таблица с гранулярностью «страна × год» и ключом `(entity_iso3_code, year)`. Включены 15 бывших республик СССР; другие страны и агрегаты World Bank исключены явным списком ISO3.

| Поле | Правило |
|---|---|
| `gdp_ppp` | ВВП по ППС в постоянных международных долларах 2021 года |
| `population` | Население, человек |
| `gdp_per_capita_ppp` | `gdp_ppp / population` |
| `life_expectancy` | Ожидаемая продолжительность жизни, лет |
| `population_growth_pct` | Изменение населения к предыдущему году страны, % |

При построении индикаторы ODS разворачиваются в широкую таблицу условной агрегацией. Витрина пересчитывается целиком: повторный запуск заменяет таблицу и не увеличивает число строк.

## Структура

```text
World Bank API
  -> stg.world_bank_raw_pages
  -> ods.world_development_indicators
  -> dds.world_development_indicator_history
  -> dm.post_soviet_development
  -> Apache Superset
```

- `dags/` — Airflow-пайплайн ДЗ-2, дополненный построением витрины.
- `dbt/models/dm/` — код витрины.
- `dbt/tests/` — автоматические проверки.
- `scripts/setup_bi.py` — воспроизводимое создание dataset, метрик и дашборда.
- `sql/verify_hw3.sql` — запросы к витрине и сверка KPI.
- `assets/` — подтверждения результатов запуска, проверок и работы дашборда.

## Запуск

Требуются Docker и Docker Compose. Порты по умолчанию: PostgreSQL `15432`, Airflow `18080`, Superset `13000`.

```bash
cp .env.example .env
docker compose build
docker compose up -d postgres airflow-db
docker compose run --rm airflow-init
docker compose up -d airflow-webserver airflow-scheduler
```

Загрузить данные и построить все слои:

```bash
docker compose exec airflow-webserver airflow dags unpause world_bank_pipeline
docker compose exec airflow-webserver airflow dags trigger world_bank_pipeline \
  --conf '{"batch_id":"wb_1991_2024","start_year":1991,"end_year":2024}'
```

Статус виден в Airflow: <http://localhost:18080>, логин и пароль берутся из `.env`. После успешного DAG витрину и тесты можно повторить отдельно:

```bash
docker compose run --rm tools dbt run --select post_soviet_development
docker compose run --rm tools dbt test --select post_soviet_development
docker compose run --rm tools dbt run --select post_soviet_development
```

Два запуска `dbt run` должны дать одинаковое число строк и итоговые показатели.

## Проверки

dbt автоматически проверяет:

- обязательные поля и уникальность ключа страны и года;
- допустимые диапазоны показателей;
- точное совпадение ВВП в витрине и ODS.

Результат и независимая сверка KPI за 2020 год:

```bash
docker compose exec -T postgres psql -U de_user -d world_development < sql/verify_hw3.sql
```

В первом результате `mart_rows` должен совпадать с `unique_keys`, а число стран не должно превышать 15. Пустые значения отдельных индикаторов допустимы, если World Bank не опубликовал показатель для страны и года.

Проверенный результат полного запуска 13 декабря 2026 года:

| Проверка | Результат |
|---|---:|
| Сырые наблюдения API | 117 572 |
| Строки витрины после первого запуска | 510 |
| Строки витрины после повторного запуска | 510 |
| Уникальные ключи | 510 |
| Страны | 15 |
| Период | 1991–2024 |
| dbt-тесты витрины | 7/7 passed |

SQL-сверка KPI за 2020 год: население — `301252228`, ВВП на душу — `26674.52`, средневзвешенная продолжительность жизни — `71.61`.

## Superset

После успешного построения витрины (успешная задача dbt_run_mart в Airflow):

```bash
docker compose run --rm superset-init
docker compose up -d superset
docker compose exec superset python /app/course_scripts/setup_bi.py
```

Дашборд: <http://localhost:13000/superset/dashboard/post-soviet-development/>. Логин и пароль — из `.env`.

Создаются пять карточек:

- население;
- ВВП на душу населения;
- средневзвешенная по населению продолжительность жизни;
- динамика ВВП на душу;
- сравнение стран.

Фильтр `Год` по умолчанию задаёт 2020 год для KPI и сравнения стран. Линейный график исключён из этого фильтра, чтобы показывать динамику. Фильтр `Страна` изменяет все карточки.

Значения трёх KPI за 2020 год сверяются с последним запросом в `sql/verify_hw3.sql`.

## Подтверждения

### Успешный Airflow graph

Все десять задач пайплайна, включая построение витрины и dbt-тесты, завершились успешно.

![Успешный Airflow graph](assets/airflow_success_graph.png)

### Запрос к аналитической витрине

Витрина содержит по одной строке на страну и год. Ниже показаны результаты за 2020 год для всех 15 стран.

![Запрос к dm.post_soviet_development за 2020 год](assets/mart_query_2020.png)

### Повторное построение витрины

Два последовательных запуска `dbt run` завершились успешно. После каждого запуска витрина содержит 510 строк, поэтому полный пересчёт не создаёт дубли и не увеличивает результат.

![Первый успешный запуск витрины](assets/mart_run_1.png)

![Второй успешный запуск витрины](assets/mart_run_2.png)

### Автоматические dbt-тесты

Все 26 тестов проекта завершились успешно: `PASS=26`, `WARN=0`, `ERROR=0`.

![Успешные dbt-тесты](assets/dbt_tests_success.png)

### Дашборд Superset за 2020 год

Без фильтра страны дашборд показывает показатели всех 15 стран: население `301252228`, ВВП на душу `26674.52` и средневзвешенную продолжительность жизни `71.61`.

![Дашборд Superset за 2020 год](assets/superset_2020.png)

### Проверка фильтра страны

При выборе `Russian Federation` фильтр изменяет KPI и сравнение стран. Для 2020 года показаны население `145245148`, ВВП на душу `36993.03` и продолжительность жизни `71.34`.

![Дашборд Superset за 2020 год с фильтром Russian Federation](assets/superset_2020_russia.png)

## Остановка

```bash
docker compose down
```

Данные сохраняются в именованных Docker volumes. `.env`, volumes, логи, `dbt/target` и большие выгрузки не публикуются.

