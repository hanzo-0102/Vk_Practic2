# Отчёт по практической №2

**Вариант 2 — поток событий без потерь и задвоений (Streaming vs Batch)**

> Репозиторий: `architecture.drawio`, `architecture.png`, `docker-compose.yml`,
> `producer/`, `spark/jobs/`, `sql/init.sql`, `trino/`, `grafana/`,
> `docker_ps.txt`.

---

## 1. Вариант и задача

| Поле | Значение |
|---|---|
| ФИО (как в VK Education) | Наумов Владимир Денисович |
| Тема | 2 — Streaming vs Batch (поток событий без потерь и задвоений) |
| Состав решения | Kafka `events.raw` → Spark Structured Streaming (speed layer) → Iceberg/MinIO `bronze` → `silver` → PostgreSQL (минутные окна) → Grafana; Spark Batch (batch layer) → Iceberg `gold` → PostgreSQL `daily_reports` + `reconciliation_log`; Trino для SQL по озеру; Kafka `events.dlq` для битых и слишком поздних событий; checkpoint'ы Spark в MinIO |
| Данные, объём | IoT-датчики, clickstream, телеметрия сервисов: ~5 000 устройств, ~5 000 событий/с в пике, ~0,5 КБ JSON на событие → ~200 ГБ/сутки сырых данных, ~40 ГБ/сутки в Parquet. В Iceberg храню 2 года (с возможностью пересчёта), суточные агрегаты — бессрочно |

Задача такая: события приходят с задержками, дублями и вразнобой по времени. Бизнесу нужны точные суточные отчёты (batch) и живой мониторинг (streaming), при этом потери и задвоения недопустимы.

---

## 2. Источники и способы сбора

| Источник | Тип (поток / batch / CDC / документы / API) | Способ сбора |
|---|---|---|
| IoT-датчики (temperature, humidity, pressure) | поток | MQTT-брокер → ingestion-producer → Kafka `events.raw`, ключ партиции `device_id`, `acks=all`, `retries=10` |
| Clickstream web/mobile SDK | поток | HTTP-коллектор → producer → Kafka `events.raw`, тот же JSON-контракт (`event_id`, `event_time`, `device_id`, `metric`, `value`) |
| Телеметрия сервисов (агенты на хостах) | поток | агенты → Kafka producer, события идут в тот же топик и обрабатываются единым пайплайном |
| Kafka `events.raw` | поток (шина) | 3 партиции, ключ `device_id` (порядок событий одного устройства), at-least-once, retention 7 дней |
| Kafka `events.dlq` | поток (side output) | Spark пишет битый JSON и события, опоздавшие сильнее watermark; дальше ручной разбор и replay |
| Iceberg `bronze/silver/gold` в MinIO | batch + поток | запись Spark (Iceberg REST catalog), чтение Spark Batch и Trino; S3-совместимое хранилище |
| PostgreSQL `metrics` | batch/поток | serving-слой: минутные окна (upsert) и суточные отчёты (upsert), читают Grafana и BI |

Почему именно так: Kafka уже умеет переживать всплески и рестарты потребителей, поэтому я поставил её первой — она играет роль буфера. Всё, что до неё, — тонкие producer'ы без бизнес-логики; всё, что после, можно перезапускать и пересчитывать, не заглядывая повторно в источники.

---

## 3. Архитектура (draw.io)

![Архитектура](architecture.png)

Исходник: [`architecture.drawio`](architecture.drawio) (лежит в репозитории).

### Ключевые решения

| Вопрос | Решение и почему |
|---|---|
| Lambda vs Kappa | Выбрал **Lambda, но с единым ядром**: streaming и batch — это один и тот же код Spark Structured Streaming/SQL над одним Iceberg `silver`. Чистая Kappa требует бесконечно долгого хранения и replay потока и не даёт «перепосчитать заново» с минимальными затратами; чистый batch не даёт живой мониторинг. Здесь batch = replay того же `silver` за сутки, поэтому логика не дублируется — главный минус классической Lambda так и обходится |
| event-time vs processing-time | Окна считаю по **event-time**: бизнесу важен момент события, а не момент доставки. Processing-time использую только для служебных метрик самого пайплайна |
| Поздние события | Watermark 10 минут: всё, что опоздало сильнее, уходит в `events.dlq` и **не теряется** из-за особенностей `bronze`. Ночной batch переигрывает `bronze` и добавляет эти события в `silver`, `gold` и суточный отчёт |
| Дубли | Два барьера: `dropDuplicatesWithinWatermark(event_id, event_time)` в streaming и `MERGE`/`row_number() over (partition by event_id)` в batch. Sink'и независимы: Iceberg `MERGE` по `event_id`, PostgreSQL `INSERT ... ON CONFLICT` |
| Движок | Spark Structured Streaming: тот же API для batch и streaming, знаком по лабам, хватает для 5 тыс. событий/с. Flink дал бы меньшую задержку и лучшее управление state, но потребовал бы второго стека и второй реализации логики |
| Куда приземляем | MinIO + Iceberg (Lakehouse) для истории и пересчётов, PostgreSQL — для быстрого serving и Grafana. Trino читает Iceberg для ad-hoc запросов |
| Гарантии | Kafka at-least-once + независимые sink'и + checkpoint'ы в MinIO = фактически exactly-once; отдельный `reconciliation_log` сверяет streaming и batch |

---

## 4. Docker — что поднялось

Docker Desktop запущен, движок доступен (`Docker version 29.8.0`, `Docker Compose version v5.5.1`). Стенд поднят, все 10 контейнеров работают.

| Блок | Статус |
|---|---|
| Kafka + `kafka-init` (топики `events.raw`, `events.dlq`) | реализовано и запущено, healthy |
| MinIO + `minio-init` (бакеты `warehouse`, `checkpoints`) | реализовано и запущено, healthy |
| Iceberg REST catalog | реализовано и запущено (хост-порт 18181) |
| PostgreSQL + `sql/init.sql` | реализовано и запущено, healthy |
| Spark master + worker | реализовано и запущено |
| Spark Structured Streaming | реализовано и запущено, 4 активных query |
| Spark Batch (replay + отчёт + сверка) | реализовано, успешно выполнено разово |
| Trino | реализовано и запущено, healthy, читает Iceberg |
| Grafana | реализовано и запущено, `/api/health` → `database: ok` |
| producer | реализовано и запущено, 20 событий/с |

Фактический `docker ps` (он же сохранён в [`docker_ps.txt`](docker_ps.txt)):

```text
NAMES              STATUS                    PORTS
svb-spark-stream   Up 15 seconds
svb-iceberg-rest   Up 26 minutes             0.0.0.0:18181->8181/tcp
svb-spark-worker   Up 32 minutes             0.0.0.0:8082->8082/tcp
svb-spark-master   Up 32 minutes             0.0.0.0:7077->7077/tcp, 0.0.0.0:8081->8081/tcp
svb-producer       Up 33 minutes
svb-grafana        Up 36 minutes             0.0.0.0:13000->3000/tcp
svb-trino          Up 36 minutes (healthy)   0.0.0.0:18080->8080/tcp
svb-minio          Up 41 minutes (healthy)   0.0.0.0:9000-9001->9000-9001/tcp
svb-postgres       Up 41 minutes (healthy)   0.0.0.0:5432->5432/tcp
svb-kafka          Up 41 minutes (healthy)   0.0.0.0:9092->9092/tcp
```

Проверка данных:

```text
# PostgreSQL: суточный отчёт
report_date | device_type      | events_cnt | unique_devices |  avg   |  p95
2026-11-24  | click_latency_ms |       6805 |             40 | 1506.11 | 2850.48
2026-11-24  | humidity         |       6831 |             40 |   52.88 |   95.29
2026-11-24  | pressure         |       6649 |             40 |  999.95 | 1045.15
2026-11-24  | requests_per_sec |       6767 |             40 | 2493.29 | 4744.36
2026-11-24  | temperature      |       6836 |             40 |    7.38 |   41.40

# PostgreSQL: сверка streaming vs batch
report_date | stream_cnt | batch_cnt | diff_cnt | status
2026-11-24  |      36781 |     38060 |     1279 | LATE_EVENTS_COVERED_BY_BATCH

# PostgreSQL: дубли в serving-слое
v_duplicate_windows -> 0 rows

# Trino: gold.daily_metrics
count(*) = 5

# Grafana
{"database":"ok","version":"10.4.3"}
```

### Что не получилось с первого раза и как исправил

1. **Образы MinIO.** `minio/minio` и `quay.io/minio/*` на момент запуска недоступны без авторизации. Заменил на публичные `bitnamilegacy/minio` и `bitnamilegacy/minio-client`; MinIO запустил от root, иначе нет прав на запись в named volume.
2. **Iceberg REST и S3.** В образе `tabulario/iceberg-rest` одиночное `_` в имени переменной превращается в точку, поэтому `CATALOG_S3_PATH_STYLE_ACCESS` дал `s3.path.style.access`, S3FileIO ушёл в virtual-host стиль и упал на `warehouse.minio`. Исправил на `CATALOG_S3_PATH__STYLE__ACCESS` и `CATALOG_S3_ACCESS__KEY__ID` / `CATALOG_S3_SECRET__ACCESS__KEY` (двойное подчёркивание → дефис).
3. **PySpark JDBC.** В `DataFrameWriter.jdbc(url, table, mode, properties)` properties передал третьим позиционным аргументом, и они попали в `mode` (`Method mode([class java.util.HashMap]) does not exist`). Исправил на `mode="overwrite", properties=...`.
4. **Права на ivy-кэш.** Spark-контейнеры работали от uid 185, а том `spark-ivy` принадлежал root. Добавил `user: "0"` и `spark.jars.ivy=/home/spark/.ivy2`, чтобы пакеты кэшировались в томе.
5. **Ресурсы worker'а.** Worker на 2 ядра/2 ГБ не может одновременно держать streaming и batch — batch ждал ресурсы. Перед batch streaming останавливаю, после — запускаю снова.
6. **Занятые порты хоста.** 3000/8080/8181 уже были задействованы сторонними процессами, поэтому внешние порты Grafana/Trino/Iceberg пришлось поменять на 13000/18080/18181 (внутри docker-сети ничего не изменилось).

Команды запуска:

```bash
docker compose up -d kafka kafka-init minio minio-init iceberg-rest postgres trino grafana
docker compose build spark-master
docker compose up -d spark-master spark-worker
docker compose --profile demo up -d --build producer
docker compose --profile jobs up -d spark-stream

# batch: сначала освободить worker
docker compose --profile jobs stop spark-stream
docker compose --profile jobs run --rm -e REPORT_DATE=2026-11-24 spark-batch
docker compose --profile jobs start spark-stream
```

---

## 5. Описание: путь данных от источника до результата

| Шаг | Для чего | Результат |
|---|---|---|
| 1. Producer → Kafka `events.raw` | принять события от датчиков, кликов и агентов, сгладить всплески | события в 3 партициях по `device_id`, JSON с `event_id`, `event_time`, `value` |
| 2. Spark читает Kafka (`readStream`) | непрерывная обработка без потери offset'ов | микро-батчи, offset'ы фиксируются в checkpoint в MinIO |
| 3. Разбор JSON и валидация | не пускать мусор в озеро, но и не ронять пайплайн | валидные события идут дальше, битые — в `events.dlq` с причиной |
| 4. Запись в `bronze.events` | сохранить сырьё «как есть» | полная история событий, включая дубли и опоздавшие |
| 5. Watermark 10 мин + `dropDuplicatesWithinWatermark` | считать по event-time и отсечь дубли | дедуплицированный поток в пределах допустимого опоздания |
| 6. `MERGE INTO silver.events` по `event_id` | идемпотентно материализовать чистые события | `silver` без дублей, партиции по дням и `device_id` |
| 7. Минутные окна → PostgreSQL `realtime_metrics_1m` | живой мониторинг | count, unique devices, avg, p95 по типу устройства; upsert по (window, device_type) |
| 8. Grafana поверх PostgreSQL | показать дежурному, что происходит сейчас | дашборд: события в минуту, avg/p95, последние окна |
| 9. Поздние/битые → `events.dlq` | не потерять и не задублировать, разобрать вручную | DLQ-топик с причиной (`invalid_schema`, `late_beyond_watermark`) |
| 10. Ночной batch: replay `bronze` → `silver` | догнать всё, что streaming не увидел | `silver` полный за сутки, дедуп по `event_id` |
| 11. Агрегация → `gold.daily_metrics` | точные суточные показатели | count, unique, avg, min, max, p95 по `device_type` и дате |
| 12. Выгрузка в PostgreSQL `daily_reports` | отдать бизнесу готовый отчёт | суточные строки, идемпотентный upsert |
| 13. `reconciliation_log`: stream vs batch | доказать отсутствие потерь и дублей | `OK`, `LATE_EVENTS_COVERED_BY_BATCH`, `DUPLICATES_SUSPECTED` или `STREAM_DATA_ABSENT` |
| 14. Trino по Iceberg | произвольные запросы аналитика | SQL по `silver`/`gold` без нагрузки на PostgreSQL |

### Результаты прогонов

| Метрика | Значение |
|---|---|
| События в `bronze` за сутки (включая дубли и опоздавшие) | 38 801 |
| События в `silver`/`gold` после дедупа и replay | 38 060 |
| Строк в `daily_reports` | 5 (по типам устройств) |
| Строк в `gold.daily_metrics` (Trino) | 5 |
| Минутных окон в `realtime_metrics_1m` (на момент проверки) | 241 / 23 529 событий |
| Событий в `events.dlq` (битые + поздние) | 3 799 |
| Дублей в serving-слое (`v_duplicate_windows`) | 0 |
| Расхождение сверки `stream` vs `batch` | 1 279 событий, `LATE_EVENTS_COVERED_BY_BATCH` |

Расхождение 1 279 — это ровно те события, которые опоздали сильнее watermark: streaming их в окна не взял, batch поднял из `bronze` и догнал `silver`, `gold` и `daily_reports`. Отрицательного расхождения на корректной сверке нет.

Отдельно: в журнале осталась одна историческая строка `DUPLICATES_SUSPECTED` (`diff = -569`) — это результат первого запуска сверки, когда batch сравнивался с «живым» потоком, который продолжал писать после снимка. Логику исправил: теперь `stream_cnt` берётся по `window_end <= max(event_time)` снимка batch, и сверка стала честной. Строку оставил как след отладки.

---

## 6. Выводы

Главный вывод для меня: «Streaming vs batch» — это не выбор между одним и другим, а разделение задач. Streaming отвечает за быстроту (проверка данных каждую минуту), а batch — за точность и полноту (ежедневный отчёт, учитывающий все опоздавшие данные). Если пытаться делать и то, и другое одновременно одним способом, придётся либо долго ждать для проверки данных, либо доверять отчёту, который по своей природе видит не всё.

Второй вывод: правильная работа зависит не от сложного программного обеспечения, а от трёх простых вещей: **временная метка событий + контрольные точки**, **удаление дубликатов по стабильному ключу** и **идемпотентная запись (запись без повторений)**. Kafka обеспечивает запись данных хотя бы один раз, а точное количество записей достигается уже на этапе сохранения данных. Контрольные точки в MinIO позволяют продолжить работу с того места, где она была остановлена, без потери данных. Отдельный журнал сверки важен, так как он превращает «мы надеемся, что не потеряли» в проверяемый факт. Важно сверять данные по одной границе, чтобы избежать ложных ошибок, что я и проверил на практике.

Третий вывод: batch-слой в Lambda не должен быть отдельной реализацией логики. Один и тот же код Spark и один Iceberg silver решают главную проблему классической Lambda — расхождение данных между потоковой и пакетной обработкой. Поэтому я выбрал вариант «Lambda с единым ядром», а не чистые Lambda или Kappa.

Что можно улучшить: можно выделить Spark-задачи в отдельные группы ресурсов, добавить автоматический разбор очереди недоставленных сообщений, перейти на использование реестра схем и настроить уведомления по журналу сверки. Но базовая архитектура уже отвечает требованиям задачи: нет потерь данных (благодаря bronze и контрольным точкам), нет дубликатов (благодаря event_id и идемпотентным sink'ам), а точность ежедневного отчёта подтверждается сверкой.

### Мой любимый десерт

Вообще кофе, но если его не считать, то можно и тирамису 🦊