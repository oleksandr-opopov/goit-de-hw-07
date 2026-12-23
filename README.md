# goit-de-hw-07: Apache Airflow

DAG `oleksandr_popov_hw7_medal_counts`, файл [dags/hw7_medal_counts.py](dags/hw7_medal_counts.py).

| # | Task | Що робить |
|---|------|-----------|
| 1 | `create_table` | `CREATE TABLE IF NOT EXISTS oleksandr_popov.medal_counts` (`id` AUTO_INCREMENT PK, `medal_type`, `count`, `created_at`) |
| 2 | `pick_medal` | `random.choice(['Bronze', 'Silver', 'Gold'])`, результат іде в XCom |
| 3 | `pick_medal_task` | `BranchPythonOperator`: обирає `count_bronze` / `count_silver` / `count_gold` |
| 4 | `count_*` | `INSERT ... SELECT '<medal>', COUNT(*), NOW() FROM olympic_dataset.athlete_event_results WHERE medal = '<medal>'` |
| 5 | `generate_delay` | `PythonOperator` з `time.sleep(n)`, `trigger_rule=one_success` (дві невибрані гілки мають статус skipped) |
| 6 | `check_for_correctness` | `SqlSensor`: `TIMESTAMPDIFF(SECOND, MAX(created_at), NOW())`; успіх, якщо ≤ 30 с, інакше одразу failed |

Затримка задається параметром `delay_seconds` (типово 5):

- **Успіх:** Trigger DAG без конфігурації.
- **Падіння сенсора:** Trigger DAG w/ config → `{"delay_seconds": 35}`.

Підключення: `goit_mysql_db` (MySQL). Схема й таблиця задаються константами `SCHEMA` / `TABLE` на початку файлу.

## Скриншоти

### 1. Структура DAG (Graph view, без запусків)

![DAG graph](screenshots/dag_graph.png)

### 2. Два запуски поруч (Grid view)

Запуск `run_success` (`delay_seconds = 5`) — success. Запуск `run_sensor_fail` (`delay_seconds = 35`) — failed: червона колонка, `check_for_correctness` failed.

![Grid: два запуски](screenshots/grid_both_runs.png)

### 3. Граф успішного запуску

Усі задачі success, дві невибрані гілки `count_*` — skipped.

![Graph: run_success](screenshots/run_success_graph.png)

### 4. Граф запуску з падінням сенсора

`check_for_correctness` — failed (червона рамка), `generate_delay` — success.

![Graph: run_sensor_fail](screenshots/run_sensor_fail_graph.png)

### 5. Лог упалого сенсора

Лог задачі `check_for_correctness` у запуску `run_sensor_fail`: SQL-запит до `medal_counts`, далі `AirflowException: Failure criteria met. self.failure(39) returned True`. Вік останнього запису 39 с, більше за поріг 30 с.

![Лог: сенсор failed](screenshots/sensor_failed_log.png)

### 6. Вміст таблиці `oleksandr_popov.medal_counts`

Результат `SELECT` після двох запусків. Обидва рядки містять 750, що збігається з `COUNT(*)` для `Gold` у джерелі.

![Таблиця medal_counts](screenshots/medal_counts_table.png)

## Як перевірено

- Airflow 2.10.5 (`apache/airflow:2.10.5-python3.11`) у podman-контейнері, планувальник і веб-інтерфейс в одному контейнері (`standalone`).
- MySQL 8.0 у podman-контейнері, обидва контейнери в мережі `hw7net`.
- Провайдер `apache-airflow-providers-mysql` 6.0.0, `mysql-connector-python`. Підключення `goit_mysql_db` задане змінною `AIRFLOW_CONN_GOIT_MYSQL_DB` з `client=mysql-connector-python`.
- Джерело `olympic_dataset.athlete_event_results` — тимчасова таблиця з 3000 **синтетичних** рядків (по 750 на Bronze, Silver, Gold і NA). Реальний датасет курсу не використовувався, тому числа не еталонні.

## GitHub Actions: перевірка та деплой DAG

Файл [.github/workflows/deploy-dags.yml](.github/workflows/deploy-dags.yml) запускається на кожен push у `main`, що змінює `dags/`:

1. **validate**: запускає [ci/check_dags.py](ci/check_dags.py) в образі `apache/airflow:2.10.5-python3.11`. Job падає, якщо DAG не імпортується або зникли очікувані DAG.
2. **deploy**: копіює `dags/` на сервер Airflow через `rsync` по SSH. Job пропускається, поки не задано змінну репозиторію `AIRFLOW_DAGS_PATH`.

Для деплою потрібні секрети `AIRFLOW_SSH_KEY`, `AIRFLOW_SSH_HOST`, `AIRFLOW_SSH_USER` і змінна `AIRFLOW_DAGS_PATH` (шлях до папки DAG на сервері).
