# Trip Service

Сервис поездок на Go: HTTP и gRPC над общими usecase, координаты и фоновые запросы Push, события завершения и идемпотентные команды Kafka. ЛР4 развивает принятую реализацию ЛР1–ЛР3; прежние HTTP-контракты и миграции сохранены.

## Возможности

| Метод | Маршрут | Назначение |
| --- | --- | --- |
| `POST` | `/api/v1/trips` | Создать поездку (`201`) |
| `GET` | `/api/v1/trips/{tripId}` | Получить поездку (`200` или `404`) |
| `POST` | `/api/v1/trips/{tripId}/finish` | Завершить поездку (`200` или `409`) |
| `POST` | `/api/v1/trips/{tripId}/positions` | Сохранить координату (`201`; ошибки `400/404/409`) |
| `GET` | `/api/v1/trips/{tripId}/positions` | Все точки маршрута (`200` или `404`) |
| `GET` | `/health` | Проверить работу HTTP-сервера |
| `GET` | `/ready` | Проверить доступность PostgreSQL |

Создание поддерживает необязательный заголовок `Idempotency-Key` (UUID). Повтор с тем же ключом и телом возвращает ту же поездку (`200`), с другим телом - `409 idempotency_conflict`. Ключи хранятся 24 часа. Ошибки API представлены в формате RFC 9457 (`application/problem+json`).

**Стек:** Go 1.27, `net/http`, chi, PostgreSQL, pgx/pgxpool, Squirrel, Goose, oapi-codegen, OpenTelemetry, `slog`. Для тестов - `gomock` и `httptest`.

## Быстрый запуск

Команды выполняются из корня проекта **в Linux/WSL**. Нужны Go 1.27.0, Docker, `tripgoctl` и protoc 3.21.12 для генерации. Версии Go-инструментов закреплены в `go.mod` (`tool`); `make generate` проверяет версию protoc.

```bash
# PostgreSQL, Push Service, Redpanda/Console и наблюдаемость (lab = 4)
tripgoctl cluster start
tripgoctl environment start
tripgoctl connect

# Подготовка базы и запуск сервера
make migrate
make run
```

HTTP API будет доступен на `http://localhost:8080`. `tripgoctl connect` показывает адрес базы и ссылки на интерфейсы наблюдаемости.

**Настройка OTLP.** В `.env.example` указан стандартный `http://localhost:4318`, но локальный порт коллектора, выданный `tripgoctl connect`, может отличаться. Если в `.env` отсутствует `OTEL_EXPORTER_OTLP_ENDPOINT`, добавьте туда актуальный HTTP-адрес OTLP из вывода `connect`, например:

```dotenv
OTEL_EXPORTER_OTLP_ENDPOINT=http://<адрес-OTel-HTTP-из-connect>
```

`make run` последовательно загружает `.env.example` и `.env`, поэтому локальное значение имеет приоритет. `.env` не коммитится; после пересоздания окружения адрес следует проверить заново.

## Проверка и сборка

```bash
make generate           # OpenAPI-код и моки через go:generate
make test               # все unit/HTTP-тесты с race detector; покрытие domain/usecase
make test-integration   # все integration-пакеты: PostgreSQL и Redpanda
make lint               # golangci-lint по .golangci.yml
make build              # сборка исполняемого файла
make docker-build       # многостадийный Docker-образ
make build VERSION=1.2.3 # service.version через -ldflags (по умолчанию dev)
make docker-build VERSION=1.2.3
```

Для `make test-integration` необходимы доступные PostgreSQL и Redpanda и корректный `DATABASE_URL` в `.env`; можно переопределить его через `TEST_DATABASE_URL`. Все интеграционные тесты, включая унаследованные, создают отдельную схему на тест, прогоняют настоящие Goose-миграции и удаляют только эту схему. Интеграционные тесты используют тег `integration`; unit-тестам БД не нужна. Makefile использует POSIX shell. Для воспроизводимости в Windows/WSL Makefile, `.env.example`, Go и shell-файлы закреплены с LF.

После `make run` в другом терминале создайте поездку и подставьте её `id` из ответа в `TRIP_ID`:

```bash
curl -fsS http://localhost:8080/ready
curl -fsS -X POST http://localhost:8080/api/v1/trips \
  -H 'Content-Type: application/json' \
  -d '{"user_id":"10000000-0000-4000-8000-000000000001","driver_id":"20000000-0000-4000-8000-000000000001","start_point":{"latitude":59.93,"longitude":30.33},"end_point":{"latitude":59.94,"longitude":30.34},"price":100}'

TRIP_ID='<id созданной поездки>'
curl -i -X POST "http://localhost:8080/api/v1/trips/$TRIP_ID/positions" \
  -H 'Content-Type: application/json' \
  -d "{\"coordinates\":{\"latitude\":59.93,\"longitude\":30.33},\"recorded_at\":\"$(date -u +%FT%TZ)\"}"
curl -fsS "http://localhost:8080/api/v1/trips/$TRIP_ID/positions"
tripgoctl environment logs push-service
```

POST координаты должен вернуть `201`, GET — сохранённую точку. Замена `coordinates` на `Coordinates` должна дать `400 invalid_request` без изменения маршрута. Если перестать отправлять координаты, после `POSITION_STALE_AFTER` и очередного тика в логах Push появится `REQUEST_POSITION`. Для повторного создания используйте другой `driver_id` либо завершите предыдущую поездку через `POST /api/v1/trips/{tripId}/finish`.

## Архитектура

```text
.
├── cmd/trip-service/              запуск и graceful shutdown
├── internal/
│   ├── config/                    конфигурация приложения
│   ├── container/                 сборка зависимостей
│   ├── domain/trip/               модель, правила и ошибки
│   ├── usecase/trip/
│   │   ├── create/                создание поездки
│   │   ├── get/                   получение поездки
│   │   ├── finish/                завершение поездки
│   │   └── positions/             сохранение координат и чтение маршрута
│   ├── http/
│   │   ├── trip/{create,get,finish,positions}/ HTTP-обработчики
│   │   ├── domainerror/           преобразование ошибок в RFC 9457
│   │   └── middleware/            Recover → Tracing → Logging → Metrics
│   ├── repository/trip/           запросы PostgreSQL
│   ├── worker/positions/          scanner, bounded priority queue, worker pool
│   ├── grpc/trip/                 create, get, finish, positions, watch
│   ├── consumer/tripcommands/     JSON, DLQ и продолжение трейса
│   ├── gateway/push/              gRPC-клиент; HTTP для совместимости ЛР3
│   ├── infra/
│   │   ├── postgres/              трассировка SQL
│   │   │   └── transaction/       управление транзакциями
│   │   ├── kafka/                 franz-go, producer, consumer, lag
│   │   ├── rpc/                   RPC-инструментация и W3C metadata
│   │   └── telemetry/             OpenTelemetry и JSON-логи
│   └── generated/                 OpenAPI и protobuf (не редактировать вручную)
├── contracts/openapi/             исходный контракт API
└── migrations/                    схема базы данных
```

**Зависимости направлены внутрь.** Домен не зависит от HTTP, PostgreSQL и OTel. Usecase использует доменную модель и узкие интерфейсы из собственных `contract.go`; HTTP-обработчики также описывают свои зависимости на стороне потребителя. Конкретные реализации связываются в `internal/container`, без DI-фреймворка. Границы слоёв дополнительно контролирует `depguard`.

**Почему нет отдельного `model`.** Между слоями используется `domain.Trip`: модель поездки пока едина, поэтому промежуточная структура не добавляет полезной изоляции. При появлении различных контрактов слоёв будет оправдано выделение отдельной модели.

**Транзакции и конкурентность.** Менеджер в `internal/infra/postgres/transaction` выполняет `COMMIT` или `ROLLBACK`. Создание поездки и записи в истории статусов атомарно. Частичный уникальный индекс не позволяет водителю иметь более одной активной поездки; завершение выполняется условным `UPDATE`. Идемпотентность основана на резервировании ключа в транзакции и сравнении SHA-256 хэша тела запроса. Контракт OpenAPI и миграции в ЛР2 не изменялись.

Usecase проверяет допустимость завершения через `CanFinish`, а PostgreSQL атомарно меняет статус и задаёт `finished_at`. `now()` внутри одной транзакции даёт согласованное время поездки и истории. `COMMIT` использует контекст запроса с таймаутом; `ROLLBACK` - `context.WithoutCancel` с таймаутом. Неудачный откат при panic логируется, исходная panic передаётся дальше.

## Тестирование

- **Домен:** table-driven тесты правил и переходов статусов.
- **Usecase:** unit-тесты с `gomock`; моки генерируются рядом с интерфейсами в `mocks_test.go`.
- **HTTP:** `httptest`, проверка валидации, ошибок и middleware.
- **Репозиторий:** интеграционные тесты на реальном PostgreSQL, включая откат транзакции, идемпотентность и конкурентное создание поездок.

Целевой порог покрытия `internal/domain/...` и `internal/usecase/...` - не ниже 50%. Запуск тестов и линтера выполняется в Linux/WSL.

`make test` запускает тесты всех пакетов, а `-coverpkg` ограничивает измерение покрытия пакетами domain/usecase. Итог выводится из `coverage.out`.

## Логи, метрики и трейсы

На каждый HTTP-запрос пишется структурированный JSON-лог через `slog`: метод, шаблон маршрута, статус, длительность, `trace_id` и `span_id`. Тела запросов и персональные идентификаторы не используются как метки метрик. Порядок middleware: **Recover → Tracing → Logging → Metrics → Router**.

Трейсы HTTP и запросов PostgreSQL отправляются по OTLP в коллектор; для pgx используется `otelpgx`. Данные можно просматривать в **Jaeger**, а метрики - в **Prometheus/Grafana**. Адреса выводит `tripgoctl connect`. Недоступность коллектора не должна останавливать HTTP API.

OTel SDK читает `OTEL_TRACES_SAMPLER` и `OTEL_TRACES_SAMPLER_ARG`; например, `parentbased_traceidratio` и `0.1` включают выборку 10% корневых трейсов. `OTEL_METRIC_EXPORT_INTERVAL` задаётся в миллисекундах (`10000` в `.env.example`). Ошибки OTel направляются в JSON-лог с уровнем Warn. Гистограммы длительности используют секунды и границы от `0.005` до `10`. Шаблоны маршрутов берутся из chi, поэтому UUID не попадают в метки.

Основные метрики:

| OpenTelemetry | В Prometheus |
| --- | --- |
| `http.server.request.duration` | `http_server_request_duration_seconds_*` |
| `http.server.active_requests` | `http_server_active_requests` |
| `db.client.operation.duration` | `db_client_operation_duration_seconds_*` |
| `tripgo.trips.created` | `tripgo_trips_created_total` |
| `tripgo.trips.completed` | `tripgo_trips_completed_total` |

Для быстрой проверки отправьте `POST /api/v1/trips`, затем откройте в Jaeger трейс запроса и убедитесь, что в нём есть вложенные SQL-спаны. В Grafana → Explore → Prometheus проверьте:

```promql
http_server_request_duration_seconds_count
tripgo_trips_created_total
tripgo_trips_completed_total
```

Исторические скриншоты **ЛР2**: [трейсы Jaeger](docs/screenshots/Jaeger/) и [метрики Grafana](docs/screenshots/Grafana/). [Снимки первой итерации ЛР3](docs/screenshots/Lab3/README.md) отражают прежнюю семантику метрик. Актуальные снимки ЛР3 после исправлений: [Grafana](docs/screenshots/Lab3-review/overview.png) и [Jaeger](docs/screenshots/Lab3-review/jaeger.png). На Grafana показаны максимумы за окно нагрузки 27.11.2026 12:28:00–12:29:41 (UTC+5): очередь 10, занятых воркеров 2; на Jaeger — worker span и вложенный HTTP Push span.

## Конфигурация ЛР1–ЛР3

`make run` загружает `.env.example`, затем `.env`. Приложение требует все перечисленные ниже значения; отсутствующие и неположительные размеры/таймауты отклоняются на старте. Адреса PostgreSQL, Push и OTLP берутся из текущего `tripgoctl connect`, примерные порты не заменяют эту команду.

| Переменные | Значения в `.env.example` / назначение |
| --- | --- |
| `HTTP_ADDR` | `:8080` |
| `HTTP_READ_TIMEOUT`, `HTTP_READ_HEADER_TIMEOUT` | `10s`, `5s` |
| `HTTP_WRITE_TIMEOUT`, `HTTP_IDLE_TIMEOUT` | `10s`, `60s` |
| `LOG_LEVEL`, `SHUTDOWN_TIMEOUT` | `info`, `10s`; единый бюджет остановки |
| `DATABASE_URL` | Строка PostgreSQL из `.env` |
| `DATABASE_MAX_CONNS`, `DATABASE_MIN_CONNS` | `10`, `2` |
| `DATABASE_MAX_CONN_LIFETIME` | `30m` |
| `DATABASE_CONNECT_TIMEOUT`, `DATABASE_QUERY_TIMEOUT` | `5s`, `3s` |
| `POSITION_CHECK_INTERVAL` | `30s`; частота обхода и повторного запроса без ответа |
| `POSITION_STALE_AFTER` | `60s`; порог отсутствия координат |
| `POSITION_WORKERS` | `4`; постоянных воркера |
| `POSITION_QUEUE_SIZE` | `100`; максимум ожидающих задач, без in-flight |
| `POSITION_SCAN_BATCH_SIZE` | `100`; размер SQL-батча, бонус 1 |
| `PUSH_HTTP_URL` | Базовый HTTP URL из `.env`; гейтвей добавляет `/api/v1/push` |
| `PUSH_REQUEST_TIMEOUT` | `1s`; одна попытка, включая соединение и чтение ответа |
| `OTEL_SERVICE_NAME` | `trip-service` |
| `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_PROTOCOL` | Endpoint из `.env`, `http/protobuf` (также поддерживается `grpc`) |
| `OTEL_RESOURCE_ATTRIBUTES` | `service.namespace=tripgo,deployment.environment=local` |
| `OTEL_TRACES_SAMPLER`, опционально `OTEL_TRACES_SAMPLER_ARG` | `parentbased_always_on`; аргумент для sampler с вероятностью |
| `OTEL_METRIC_EXPORT_INTERVAL` | `10000` мс; читает OTel SDK |
| Опционально `OTEL_EXPORTER_OTLP_TIMEOUT` | Таймаут экспорта в мс, стандартная настройка OTel SDK |

`config/trip-service.env.example` — сохранённый справочник курса. Рабочий набор ЛР4 находится в корневом `.env.example`. Прикладные retries, outbox и rate limiter ЛР5 не реализованы.

## Координаты и транзакция

```http
POST /api/v1/trips/{tripId}/positions
Content-Type: application/json

{"coordinates":{"latitude":59.935,"longitude":30.335},"recorded_at":"2026-11-12T00:00:00Z"}
```

Обязательны оба числа и RFC3339 timestamp; `null`, неизвестные поля, неверные типы и несколько JSON-значений отвергаются. Имена ключей проверяются точно после JSON unescape на обоих уровнях: `Coordinates`/`Latitude` недопустимы. Повторяющиеся ключи, включая эквивалентные escape-написания, дают `400 invalid_request`, без перезаписи значений. Домен проверяет диапазоны и время не более минуты в будущем. Ошибки преобразуются единственным `http/domainerror`: `invalid_request`, `trip_not_found`, `trip_completed`. GET возвращает `{"positions":[]}` для существующей поездки без точек; порядок - `recorded_at ASC, id ASC`.

Usecase вызывает `TxManager`: условный `UPDATE trips ... WHERE status='active'` блокирует строку и обновляет `last_position_at=GREATEST(last_position_at, recorded_at)`, затем вставляется `trip_positions`. В PostgreSQL `GREATEST` игнорирует NULL. Завершение блокирует ту же строку: после ожидания PostgreSQL перепроверяет `active`. Ошибка вставки откатывает timestamp. Поздние координаты сохраняются в маршруте, но timestamp не уменьшают. Только после успешного COMMIT отменяется ожидающий запрос и увеличивается `tripgo.positions.saved`.

## Опрос устаревших поездок

```text
time.Ticker → scanner → bounded priority queue → fixed workers → gRPC Push Service
                            ↑ cancel после COMMIT координаты
```

Одна постоянная горутина сканера синхронно читает батчи; новые тики не создают параллельных обходов. SQL вычисляет `status='active' AND COALESCE(last_position_at,started_at) < now() - POSITION_STALE_AFTER`. Таймаут есть у SQL и у каждого Push-вызова. Ошибка БД не останавливает последующие тики. Повторная отправка возможна на следующем тике, если поездка осталась stale; отдельного retry, cooldown или хранения времени последней команды нет.

**Бонус 1: keyset.** Курсор - точная пара `(COALESCE(last_position_at,started_at), id)` последней прочитанной строки. WHERE-продолжение и ORDER BY используют один ключ; LIMIT параметризован, OFFSET отсутствует. При переполнении разбирается уже загруженный батч, дальнейшие батчи не читаются; следующий тик начинает с начала. Тест на 250 поездках с batch=100 доказывает три запроса без пропусков. Это READ COMMITTED, а не snapshot: конкурентные изменения могут перемещать строки между страницами; следующий тик повторяет обход. Обновлённые координаты делают поездку свежей и исключают её из дальнейшей stale-выборки. Временная карта отмен в текущем обходе также предотвращает постановку устаревшего SQL-результата после COMMIT.

**Бонус 2: приоритет.** Min-heap владеет ожидающими заданиями, порядок - timestamp, затем UUID. Обязательный буферизованный канал `slots` ёмкостью `POSITION_QUEUE_SIZE` хранит ровно один токен на элемент heap. Канал и heap меняются под одним mutex; канал не является второй очередью. Воркеры ждут `sync.Cond`, проверяя heap под тем же mutex: сигнал не теряется, токены не читаются вне блокировки. Канал не закрывается; закрытое состояние и broadcast исключают send-on-closed-channel. Mutex никогда не держится во время SQL/HTTP.

`pending` охватывает queued и in-flight. При полной очереди более старая задача вытесняет самую свежую ожидающую; иначе дропается новая. Поиск вытесняемой задачи занимает O(queue size), извлечение/отмена - O(log queue size); для небольшого ограниченного буфера это проще второго heap. При COMMIT координаты queued-задача удаляется сразу вместе с токеном; in-flight получает отмену контекста, но сохраняет дедупликацию до выхода вызова. Отмену уже принятого удалённым сервисом пуша гарантировать нельзя. Вытесненная задача освобождает запись дедупликации и вновь обнаруживается БД.

Семантика метрик: новая принятая задача даёт `stale_checks{result=queued}`; повторная queued/in-flight задача — `duplicate`; отклонённая новая — `dropped`. При вытеснении новая считается queued, вытесненная даёт один `stale_checks{result=dropped}` с Warn. Инвалидированный свежей координатой SQL-результат пропускается без изменения этих счётчиков. Отмена ожидающей задачи после COMMIT даёт ровно один `position_requests{result=cancelled}`, без duration. Повторный Cancel и отмена отсутствующей задачи не учитываются. In-flight сохраняется в pending до завершения: контекст Push отменяется; фактический неуспешный вызов учитывается как error и имеет duration. Если вызов ещё не начинался, outcome/duration не записываются. Переполнение и shutdown не создают cancelled.

При `PUSH_TRANSPORT=http` сохранённый гейтвей ЛР3 отправляет `kind=REQUEST_POSITION`, `recipient_id=driver_id`, `data.trip_id` и новый UUID `request_id`. Принимает только HTTP 202. `StatusError.Status` различает 400/429/503 и другие ответы; транспортные ошибки сохраняют цепочку `%w`. Ответ закрывается и ограниченно вычитывается; редиректы не создают дополнительных попыток. Transport принадлежит приложению.

### Индекс и миграции

Миграция 00004 добавляет колонку и официальную таблицу с FK, CHECK и индексом маршрута. Миграция 00005 с `NO TRANSACTION` создаёт/удаляет `CONCURRENTLY` частичный expression index:

```sql
CREATE INDEX CONCURRENTLY trips_active_position_idx
ON trips (COALESCE(last_position_at, started_at), id) WHERE status = 'active';
```

Предикат, временное выражение и порядок совпадают с запросом. На 30 000 строках, из которых 250 stale, `EXPLAIN (ANALYZE, BUFFERS)` показал `Index Scan using trips_active_position_idx` для первой порции и keyset-продолжения; `enable_seqscan` не менялся. Чтобы получить оба плана на собственных изолированных данных, выполните из корня в Linux/WSL:

```bash
set -a
. ./.env
set +a
go test -race -tags=integration -count=1 -run '^TestStaleIndexExplain$' -v ./internal/repository/trip
```

Тест создаёт отдельную схему, применяет миграции, заполняет таблицу, выполняет `ANALYZE`, печатает оба плана и удаляет свою схему. На очень маленькой таблице PostgreSQL может обоснованно предпочесть seq scan.

### Остановка

После SIGINT/SIGTERM HTTP перестаёт принимать запросы и дожидается активных. Затем `Worker.Shutdown` отменяет сканер, ждёт завершения SQL, закрывает постановку и дренирует heap постоянными воркерами. Их контекст независим от уже отменённого signal context. При истечении общего дедлайна контексты вызовов отменяются, ожидающий буфер очищается. Далее закрываются Push Transport, PostgreSQL и OTel. `main` ограничивает ожидание очистки тем же общим бюджетом и при превышении пишет ошибку и завершает процесс. При принудительном выходе принятые задачи могут остаться неотправленными; следующий процесс снова обнаружит stale-поездки в PostgreSQL. Подтверждения доставки и exactly-once эта ЛР не реализует.

### Метрики ЛР3

| OTel | Тип / атрибуты | Имя в реальном Prometheus |
| --- | --- | --- |
| `tripgo.positions.saved` | counter | `tripgo_positions_saved_total` |
| `tripgo.stale_checks` | counter, result queued/duplicate/dropped | `tripgo_stale_checks_total` |
| `tripgo.position_requests.queue.size` | gauge, ожидающие | `tripgo_position_requests_queue_size` |
| `tripgo.position_requests.workers.active` | gauge, in-flight | `tripgo_position_requests_workers_active` |
| `tripgo.position_requests` | counter, result success/error/cancelled | `tripgo_position_requests_total` |
| `tripgo.position_requests.duration` | histogram, секунды, result success/error | `tripgo_position_requests_duration_seconds_*` |
| `tripgo.stale_checks.rows_read` | histogram, число прочитанных строк на тик, без атрибутов | `tripgo_stale_checks_rows_read_*` |

В `Grafana → Explore → Prometheus` можно использовать `sum by(result)(rate(tripgo_position_requests_total[1m]))` и gauges из таблицы. Worker создаёт новый корневой `positions.request` со Span Link на `positions.check`; Jaeger показывает его как `FOLLOWS_FROM`. Вложенный gRPC client span (HTTP в режиме совместимости) распространяет W3C TraceContext. UUID не попадают в metric labels. Все gauges считываются согласованно под mutex. OTel экспортеры работают асинхронно; отказ коллектора логируется и не отменяет бизнес-операции.

Проверки гонок и утечек: `go test -race -count=2 ./...`, `goleak.VerifyTestMain` в worker и gateway. В unit-тестах зависимости только mockgen; управляемые каналы заменяют ожидание реального тикера.

## Дополнительно

- Docker-образ собирается в несколько стадий; итоговый контейнер основан на `distroless` и работает от `nonroot`.
- При `SIGINT` или `SIGTERM` сервер завершает приём запросов, выполняет graceful shutdown и закрывает пул соединений PostgreSQL.


## ЛР4: gRPC и кодогенерация

`make generate` генерирует OpenAPI, оба protobuf и все gomock-моки через `go:generate`.
Нужен protoc **3.21.12**; `protoc-gen-go` **v1.36.12** и `protoc-gen-go-grpc`
**v1.5.1** запускаются как закреплённые Go tools. Результат в `internal/generated/`
и соседних `*_mocks_test.go` / `mocks_test.go` должен включаться в сдаваемый diff.
`push.proto` скопирован без изменений: Go import mapping задаётся генератору.
`trip_service.proto` использует `go_package` текущего модуля; номера исходных полей сохранены.

Сервер слушает `GRPC_ADDR`, включает health/reflection. Пример после `make run`
(адрес замените, если переопределён):

```bash
grpcurl -plaintext localhost:9091 list
grpcurl -plaintext -d '{}' localhost:9091 grpc.health.v1.Health/Check
grpcurl -plaintext -d '{"user_id":"10000000-0000-4000-8000-000000000001","driver_id":"20000000-0000-4000-8000-000000000002","start_point":{"latitude":0,"longitude":0},"end_point":{"latitude":1,"longitude":1},"price":0}' localhost:9091 tripgo.trip.v1.TripService/CreateTrip
TRIP_ID='<id из CreateTrip>'
grpcurl -plaintext -d "{\"trip_id\":\"$TRIP_ID\"}" localhost:9091 tripgo.trip.v1.TripService/GetTrip
grpcurl -plaintext -d "{\"trip_id\":\"$TRIP_ID\",\"coordinates\":{\"latitude\":1,\"longitude\":2},\"recorded_at\":\"$(date -u +%FT%TZ)\"}" localhost:9091 tripgo.trip.v1.TripService/AddPosition
grpcurl -plaintext -d "{\"trip_id\":\"$TRIP_ID\",\"limit\":10}" localhost:9091 tripgo.trip.v1.TripService/ListPositions
# В отдельном терминале; затем сохраните ещё одну координату через HTTP или gRPC:
grpcurl -plaintext -d "{\"trip_id\":\"$TRIP_ID\"}" localhost:9091 tripgo.trip.v1.TripService/WatchTripPositions
grpcurl -plaintext -d "{\"trip_id\":\"$TRIP_ID\"}" localhost:9091 tripgo.trip.v1.TripService/FinishTrip
```

HTTP и gRPC используют одни экземпляры `create/get/finish/positions` из container.
В protobuf-конвертерах проверяются nil, UUID, Timestamp, координаты и числовые диапазоны;
цена 0, координаты (0,0) и Unix epoch допустимы. Нулевое Go-время не выдаётся как
заполненный Timestamp. Фильтры gRPC `from`/`to` включают границы, `limit=0` означает
все результаты, отрицательный limit и обратный диапазон запрещены. Порядок прежний:
`recorded_at, id`. Фильтрация выполняется над результатом общего List usecase;
HTTP по-прежнему возвращает весь маршрут. Это осознанное решение для учебного объёма данных.

| Ошибка | gRPC | HTTP |
| --- | --- | --- |
| Валидация | INVALID_ARGUMENT | 400 |
| ErrTripNotFound | NOT_FOUND | 404 |
| ErrTripCompleted | FAILED_PRECONDITION | 409 |
| ErrDriverBusy | ALREADY_EXISTS | 409 |
| Внутренняя | INTERNAL, без деталей | 500 |

Маппинг собран в `internal/grpc/domainerror`. Обёртка `internal/infra/rpc` обеспечивает
recover, JSON-логирование, трассировку и точные метрики для unary и streaming.
Отмена и дедлайн возвращают CANCELED/DEADLINE_EXCEEDED.

## ЛР4: Push, Kafka и inbox

По умолчанию `PUSH_TRANSPORT=grpc`. `NewGRPC` держит одно соединение с
`PUSH_GRPC_ADDR`, каждый `SendPush` ограничен `PUSH_REQUEST_TIMEOUT`. Передаются
UUID request_id, driver_id как recipient_id, REQUEST_POSITION и data.trip_id.
Соединение использует net.Dialer с Happy Eyeballs: короткий deadline не тратится
на недоступный localhost IPv6 при работающем IPv4 в WSL. Статусы Unavailable,
DeadlineExceeded и ResourceExhausted различаются в RPC-метриках и error-поле лога
воркера. `PUSH_TRANSPORT=http` оставляет прежний гейтвей для воспроизведения ЛР3.
Интерфейс RequestPosition, worker pool и его прежние тесты не изменены.

Используется один Kafka-клиент **franz-go**: чистый Go, совместимость с Redpanda,
ручной offset commit, управление назначением и приостановкой партиций. `kadm`
принадлежит тому же клиенту и используется для реального lag по данным брокера.
Production-код топики не создаёт. Контракты: [события](contracts/events/README.md).

| Топик | Ключ | Заголовки |
| --- | --- | --- |
| trip.events.v1 | trip_id | event_type, event_id, content-type=application/json, W3C |
| trip.commands.v1 | driver_id | content-type=application/json, опционально W3C |
| trip.commands.v1.dlq | исходный ключ | исходные заголовки и dlq.*; W3C текущего publish |

Событие `trip.completed` содержит event_id (UUID), trip_id/user_id/driver_id,
price (int64), started_at, finished_at, occurred_at (RFC3339 UTC). Event ID в теле
и заголовке совпадает. Оно публикуется синхронно **после фактического внешнего COMMIT**,
с таймаутом и подтверждением брокера. Ошибка даёт Error-лог и result=error,
но HTTP/gRPC Finish остаётся успешным. Условный UPDATE active → completed защищает
от повторной публикации при повторном/конкурентном Finish.

При недоступности брокера ответ HTTP/gRPC Finish может задержаться на время
публикации - до `KAFKA_REQUEST_TIMEOUT` (в `.env.example` по умолчанию `5s`).
Поездка остаётся завершённой; клиент получает успешный ответ, если его собственный
дедлайн не истёк. Ошибка публикации записывается в лог и
`tripgo.events.published{result="error"}`. Transactional outbox относится к ЛР5.

**Окно потери:** процесс может упасть после COMMIT PostgreSQL и до отправки Kafka;
либо Kafka недоступна и публикация не подтверждена за таймаут. Поездка уже completed,
повтор Finish не восстанавливает событие. Возможен и неопределённый результат
публикации при потере подтверждения. Outbox/прикладных повторов в ЛР4 нет.

Команда проверяется на точное наличие всех обязательных полей, null и типы,
включая оба числа каждой координаты и issued_at. Неизвестные поля игнорируются,
в том числе внутри координат. Имена известных полей сопоставляются точно;
бизнес-валидация выполняется существующим create usecase.

DLQ различает `invalid_message`, `validation_error`, `driver_busy` и
`processing_error`. `dlq.error` содержит конкретную безопасную ошибку входных
данных; для внутренних ошибок сохраняется обобщённый текст. Лог DLQ содержит
исходную ошибку и корректно разобранный `command_id`, без содержимого команды.
Бизнес-логи `trip created` и `trip finished` записываются общими usecase после
внешнего COMMIT, содержат `trip_id` и сохраняют контекст трассировки.

Фильтры gRPC ListPositions передаются общему usecase и применяются в PostgreSQL:
включительные `from`/`to`, `limit=0` без ограничения, порядок `recorded_at, id`.
HTTP по-прежнему возвращает весь маршрут без дополнительных query-параметров.

Алгоритм inbox (`internal/usecase/trip/command`):

1. Начать внешнюю транзакцию, взять `pg_advisory_xact_lock(hashtextextended(command_id,0))`.
2. Проверить processed_commands. Если запись есть — duplicate, без повторного create.
3. Вызвать общий create внутри той же транзакции; записать историю.
4. Вставить processed_commands с FK на уже созданную поездку; COMMIT.

Блокировка сериализует одинаковый command_id, даже в разных партициях/процессах.
Коллизия хеша только добавляет ожидание. Уникальный PK остаётся ограничением БД.
Ошибка inbox откатывает поездку и историю. Дубликат после Finish тоже распознаётся.
`internal/usecase/aftercommit` откладывает метрики, публикации и уведомления подписок
до внешнего COMMIT; rollback не выполняет эффекты. Изменения старых usecase вызваны
этой гарантией и streaming, а не заменой протокола Push.

На каждую назначенную партицию есть ограниченная очередь и один последовательный
worker; общий semaphore ограничивает число одновременно обрабатываемых сообщений.
Занятая партиция приостанавливается через PauseFetchPartitions, остальные продолжают
poll/обработку. При rebalance старые workers отменяются и завершаются до передачи
владения. Отменённая валидная команда не отправляется в DLQ.

Offset коммитится вручную после COMMIT БД или подтверждённой DLQ. Если процесс
упал между БД и offset commit, Kafka доставит команду повторно: это **at-least-once**,
inbox не даст создать вторую поездку. Более поздние сообщения партиции никогда
не подтверждаются поверх неподтверждённого раннего.

В DLQ уходит любая необработанная команда, включая конфликт и ошибку БД, без
прикладного retry. Тело и ключ сохраняются побайтно. Обязательные заголовки:
`dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`,
`dlq.original_offset`, `dlq.occurred_at`. Диагностика не раскрывает SQL/секреты.
После успешной DLQ следующая команда этой партиции обрабатывается.
Если DLQ или offset commit не подтверждены, worker останавливает эту партицию,
consumer останавливает workers старой сессии, покидает группу и полностью закрывает
старый Kafka-клиент. После KAFKA_RECOVERY_INTERVAL создаётся новый клиент той же
группы, который получает назначение и начинает с подтверждённых брокером оффсетов.
В franz-go v1.20.4 LeaveGroupContext окончательно завершает группу старого клиента;
PollRecords на нём не используется повторно. Каждый worker связан с неизменяемым
клиентом собственной сессии, а новая сессия создаётся после закрытия старой.
Это восстановление неподтверждённой доставки; отдельной политики повторов
бизнес-ошибок ЛР5 здесь нет. Горячего цикла и пропуска сообщения нет.

## ЛР4: подписки, трассировка и остановка

Подписка регистрируется до проверки поездки: конкурентный Finish либо виден в Get,
либо закрывает уже открытую подписку. Отсутствующая поездка даёт NOT_FOUND,
завершённая — FAILED_PRECONDITION. Каждый подписчик имеет собственный буфер;
переполнение закрывает RPC с RESOURCE_EXHAUSTED. Сохранение и другие подписчики
не ждут медленного клиента. Finish через любой транспорт, disconnect и shutdown
освобождают подписки. Подписки локальны одному процессу.

На RPC создаётся один sender, а не горутина на каждую отправку. При переполнении,
отмене или shutdown handler возвращается; gRPC закрывает transport stream и разблокирует даже зависший
по flow control Send. Это проверяется TCP-тестом с клиентом, переставшим читать,
а не только тестом внутренней очереди; пакет проверяется через goleak.

Штатный Finish отдельно объявляет окончание и закрывает канал координат после
завершения ранее начатых Save. Sender дренирует ограниченный буфер до EOF. Перед
транзакцией Save регистрируется счётчик ожидающего уведомления; он освобождается
после aftercommit либо rollback/ошибки COMMIT. Поэтому Finish не опережает
уведомление о точке, уже зафиксированной PostgreSQL. Дополнительной очереди точек
и постоянного журнала в Hub нет. На дренирование после Finish отведено не более
SHUTDOWN_TIMEOUT; зависший Send завершается с RESOURCE_EXHAUSTED по этому дедлайну.
Shutdown немедленно прерывает и уже дренируемые подписки в общем бюджете остановки.

W3C TraceContext передаётся metadata gRPC и Kafka headers. Producer создаёт publish
span с messaging.destination.name; consumer извлекает контекст и создаёт дочерний
consume; pgx продолжает его. Для демонстрации публикуется CreateTripCommand:
production-потребителя trip.events.v1 нет. Span Links фоновых задач ЛР3 сохранены.

Единый SHUTDOWN_TIMEOUT: остановить приём сообщений и закрыть долгие подписки,
параллельно завершить HTTP и gRPC (GracefulStop), доработать текущие сообщения,
остановить worker pool, закрыть Push/Kafka/БД и телеметрию. По дедлайну допустим Stop,
внешний main ограничивает весь shutdown общим бюджетом.

| Новая переменная | Пример / назначение |
| --- | --- |
| GRPC_ADDR | :9091 |
| PUSH_GRPC_ADDR | адрес из .env |
| PUSH_TRANSPORT | grpc; http для совместимости |
| BROKER_BROKERS | адреса из .env, через запятую |
| TRIP_EVENTS_TOPIC / TRIP_COMMANDS_TOPIC / TRIP_COMMANDS_DLQ_TOPIC | trip.events.v1 / trip.commands.v1 / trip.commands.v1.dlq |
| CONSUMER_GROUP | trip-service |
| KAFKA_REQUEST_TIMEOUT | 5s; обработка, publish, commit и запросы lag ограничены по времени |
| KAFKA_RECOVERY_INTERVAL | 1s; частота проверки отказа ack и пауза перед повторным вступлением |
| CONSUMER_WORKERS | 3; максимум параллельных сообщений |
| CONSUMER_BATCH_SIZE | 60; максимум записей одного poll, ограничивает память |
| GRPC_STREAM_BUFFER_SIZE | 64; координат на подписчика |

Все новые размеры/таймауты положительны и приходят из env. Таймаут rebalance
производен от Kafka timeout (три бюджета для обработки/завершения).

| Инструмент OTel | Тип, единица | Атрибуты |
| --- | --- | --- |
| rpc.server.duration | Histogram, s | rpc.method, rpc.grpc.status_code |
| rpc.client.duration | Histogram, s | rpc.method, rpc.grpc.status_code |
| messaging.publish.duration | Histogram, s | messaging.destination.name |
| tripgo.events.published | Counter | event_type, result=ok/error |
| tripgo.commands.consumed | Counter | result=ok/duplicate/dlq |
| tripgo.consumer.lag | Gauge | без прикладных атрибутов; реальное отставание группы |

В rpc.method — полный путь метода, в rpc.grpc.status_code — `codes.Code.String()`
(например OK, Unavailable, DeadlineExceeded, ResourceExhausted). Счётчик команд
обновляется после БД либо подтверждённой DLQ. Lag — сумма end offset минус committed
по группе; при ошибке брокера вымышленный ноль не записывается. Метрики ЛР2/ЛР3 сохранены.

## Проверка ЛР4

```bash
make generate
go build ./...
make build
make test
go test -race -count=2 ./...
go vet ./...
make lint
make test-integration
make docker-build
```

Integration-тесты используют отдельную схему PostgreSQL и собственные временные
топики/группы; очищают только созданные ими данные. Проверяют API обоих транспортов,
HTTP-идемпотентность, inbox/rollback/конкурентность, один completed event, DLQ и
следующую команду, независимость партиций, rebalance и gauge lag.

Для ручной проверки возьмите адреса из `tripgoctl connect`: положите валидную команду,
её дубль и повреждённое сообщение через Console. Сверьте поездку в API, DLQ headers,
`rpk group describe trip-service --brokers "$BROKER_BROKERS"`, Prometheus и Jaeger.
При остановленном брокере HTTP/gRPC должны отвечать, а после его возврата consumer
должен продолжить работу. Не останавливайте окружения других лабораторных.

Снимки реальных интерфейсов: [DLQ](docs/screenshots/Lab4/dlq.png),
[сквозной трейс](docs/screenshots/Lab4/jaeger.png). Материалы ЛР2/ЛР3 сохранены.
