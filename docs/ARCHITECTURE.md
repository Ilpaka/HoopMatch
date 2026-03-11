# HoopMatch — архитектура

Этот документ объясняет «почему так». Если ищете API-справочник — `docs/API.md`. Если хотите продуктовую часть — `docs/BUSINESS.md`.

## Сервисы и зачем они порознь

```mermaid
flowchart LR
  CLI[hoopctl] -->|gRPC| Auth
  CLI -->|gRPC| Match
  CLI -->|gRPC| Rating
  CLI -->|gRPC| Notification

  Match -->|gRPC| Rating
  Match -- match.events --> Kafka[(Kafka)]
  Kafka --> Rating
  Kafka --> Notification

  Auth -->|sql| PG[(Postgres)]
  Match -->|sql| PG
  Rating -->|sql| PG
```

| Сервис | Состояние | RPC паттерны |
|--------|-----------|--------------|
| auth | Postgres (users) | unary |
| match | Postgres (matches) + in-memory hub | unary + server stream + client stream + bidi |
| rating | Postgres (player_ratings, rating_history, processed_events) | unary + server stream |
| notification | в памяти (никакой БД) | unary + server stream |

Разделение не «всё в один монолит / всё в микросервисы», а такое, какое естественно ложится на доменную модель:

- Auth — независимая шкала жизни и хранения.
- Match и Rating связаны, но разные нагрузочные профили: match — это IO и стрим, rating — math + быстрые upsert.
- Notification — отдельный fan-out, чтобы можно было заменить in-memory hub на push-сервис без переписывания match.

## ADR-1. Kafka как событийный бэкбон, а не прямые синхронные вызовы

**Контекст.** На confirm-результата надо: (1) поменять статус матча, (2) пересчитать рейтинг, (3) уведомить всех участников. Это три операции, между которыми могут быть сбои.

**Альтернативы.**
- Match вызывает Rating, потом Notification синхронно через gRPC.
- Match публикует событие в Kafka, Rating и Notification подписаны и обрабатывают независимо.
- Outbox через таблицу `outbox_events` в Postgres и отдельный publisher.

**Решение.** Match публикует в Kafka, остальные подписаны. Дополнительно Match вызывает Rating напрямую через gRPC, чтобы ConfirmResult мог вернуть клиенту изменения рейтинга в том же ответе (синхронный happy-path). Если Rating недоступен — gRPC падает с deadline, но событие в Kafka всё равно опубликовано (или будет, если переедем на full transactional outbox).

**Следствия.** Rating и Notification не зависят от Match-сервиса напрямую (легко выкатывать независимо). Платим за это сложностью идемпотентности — см. ADR-3.

## ADR-2. JWT валидация локально, не через RPC к Auth

**Контекст.** Каждый запрос к Match/Rating/Notification должен быть аутентифицирован. Можно либо вызывать `AuthService.ValidateToken` через gRPC, либо валидировать JWT локально (общий секрет).

**Альтернативы.**
- Локальный JWT с HS256 и общим секретом во всех сервисах.
- Локальная валидация через RS256 и публичные ключи (JWKS endpoint).
- Сетевой вызов в Auth.

**Решение.** Для pet-проекта — HS256 локально. Это даёт нулевую сетевую стоимость на проверку токена. Минус — секрет шарится между сервисами (компрометация одного = компрометация всех), и нет централизованной точки отзыва. Это компромисс на pet-уровне; для production выбрал бы RS256 + JWKS.

**Следствия.** Auth не на критическом пути после регистрации/логина. Можно положить его на дольшее окно даунтайма без боли.

## ADR-3. Идемпотентность Kafka consumer-а через `processed_events`

**Контекст.** Kafka даёт at-least-once. Дублирующее событие `match.completed` пересчитает рейтинг дважды.

**Альтернатива.** Использовать exactly-once семантику Kafka (transactional producer + isolation_level=read_committed). Это сложно и переусложняет dev-окружение.

**Решение.** В каждом consumer-е, который меняет состояние, перед бизнес-операцией пишем `INSERT INTO processed_events (consumer, event_id) ON CONFLICT DO NOTHING`. Если строка уже была — пропускаем. Insert и UPDATE рейтинга в одной транзакции — гарантирует exactly-once-эффект.

**Следствия.** Таблица `processed_events` растёт. Для production — TTL/архивация на (consumer, processed_at).

## ADR-4. Live-events через in-memory hub, не через Kafka

**Контекст.** Когда игрок шлёт PlayerEvent в LiveSession, остальные участники должны его увидеть «мгновенно».

**Альтернативы.**
- Publish в Kafka, subscribe в Kafka из стрим-обработчика.
- In-memory hub в процессе match-сервиса.
- Redis pub/sub.

**Решение.** In-memory hub. Преимущества: нулевая задержка, нулевая зависимость, простой код, тривиальный backpressure (drop-on-full с буфером).

**Следствия.** Match не масштабируется горизонтально без sticky LB или внешнего broker. Это явно описано в README. Когда понадобится — миграция: hub ↔ Redis pub/sub проста (одна реализация интерфейса `LivePublisher`).

## ADR-5. Миграции едут embed.FS

**Контекст.** Сервису нужно накатить миграции при старте — в k8s это либо отдельный init-container, либо в Helm/Kustomize, либо в коде.

**Решение.** `go:embed migrations/*.sql` + goose `UpContext` в App.New. Миграции — часть бинарника, нет рассогласования «у меня контейнер vN, а миграции vN-1».

**Следствия.** При rollback версии надо явно делать goose down (CLI работает в Makefile). Это сознательное упрощение: для нашего масштаба «много-короткоживущих» миграций нет.

## ADR-6. Kustomize + минимальный Helm chart

**Контекст.** Чем катиться в Kubernetes — Kustomize, Helm, plain manifests?

**Решение.** Kustomize как основной путь (manifests лежат в `deploy/k8s/base`, overlays — environment-specific). Helm chart есть отдельный — он демонстрирует, что архитектура совместима с шаблонизатором, но он скелетный.

**Следствия.** Команды в Makefile (`make k8s-up`) — на Kustomize. Helm — для тех, кто захочет интегрироваться с ArgoCD / Helmfile.

## ADR-7. Один Dockerfile для всех сервисов

**Контекст.** Четыре сервиса, четыре Dockerfile дублируются на 95%.

**Решение.** Один параметризованный Dockerfile с `ARG SERVICE`, выбирающим `./cmd/${SERVICE}` для билда. Базовый образ — distroless/static, размер итогового образа ~25 MB.

**Следствия.** Билд каждого сервиса — `docker build --build-arg SERVICE=auth -t hoopmatch-auth:dev`. Make-цель `docker-build` делает это циклом для всех четырёх.

## Структура одной службы

Каждый сервис устроен одинаково — это упрощает онбординг и code review:

```
internal/<svc>/
├── app.go           # DI: конфиг → repo → service → transport → gRPC server
├── migrations.go    # embed.FS + goose
├── migrations/      # *.sql
├── repository/      # SQL, pgx, мапит row → доменную структуру
├── service/         # бизнес-логика, никаких proto-типов на интерфейсах (кроме DTO в подписях)
├── transport/       # gRPC handler, transformation proto ↔ DTO, error mapping
└── kafka/           # (опционально) producer/consumer
```

Это паттерн ports-and-adapters. Интерфейсы объявляются в `service`, имплементации — в `repository`/`kafka`. Тесты сервисного слоя используют моки (gomock).

## Тестовая стратегия

- **Property-based / invariants**: ELO (TestUpdate_ZeroSumOnEqualMatch, TestUpdate_AggregateDriftIsBounded), livehub (concurrent fan-out, race detector).
- **Unit-tests с моками**: service слой Auth/Match/Rating/Notification.
- **gRPC integration через bufconn**: транспортный слой каждого сервиса, включая все три типа streaming для match.
- **Real-postgres через testcontainers**: запускается только с `INTEGRATION=1`, чтобы обычный `go test ./...` оставался быстрым.

## Тех-долг (что заметил, но не починил в этом коммите)

- `cmd/auth/app.go` использует Auth как TokenValidator для своего же interceptor-а — это лишний слой, можно использовать общий `pkgauth.JWTValidator` (как в остальных сервисах). Это исторический артефакт от стадии, когда auth был единственным сервисом.
- Match → Rating вызов сейчас «fire-and-forget» в смысле, что Match не возвращает изменения рейтинга в `ConfirmResultResponse`. Технически в proto это поле уже можно добавить и пробросить.
- Нет HPA и PodDisruptionBudget в k8s-манифестах.
- Tracing (OTLP) задекларирован в pkg/observability, но конкретного exporter-а нет — для prod-уровня надо добавить.
