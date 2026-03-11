# HoopMatch

[![ci](https://github.com/Ilpaka/HoopMatch/actions/workflows/ci.yml/badge.svg)](https://github.com/Ilpaka/HoopMatch/actions/workflows/ci.yml)
[![Go](https://img.shields.io/badge/go-1.25-00ADD8?logo=go)](https://go.dev/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

Backend для приложения, где люди собирают быстрые баскетбольные матчи 1×1 / 2×2 / 3×3 / 5×5, договариваются о составе, фиксируют результат и видят рейтинг. Сделан как pet-project, но устроен как небольшой production-сервис: четыре gRPC-сервиса, Kafka как шина событий, Postgres под хранение, in-memory hub под live-стримы.

Цель — продемонстрировать четыре RPC-паттерна gRPC и аккуратную межсервисную развязку, не сваливаясь в учебный «hello world».

## Что внутри

- **auth** — регистрация, логин, выпуск JWT, валидация токена.
- **match** — создание / присоединение / submit / confirm. Здесь же три streaming RPC: `WatchMatch` (server stream), `SubmitEvents` (client stream), `LiveSession` (bidi).
- **rating** — ELO, лидерборд, `WatchLeaderboard`. Слушает `match.completed` из Kafka и пересчитывает рейтинг с idempotency через `processed_events`.
- **notification** — fan-out пользовательских уведомлений. Слушает все доменные события из Kafka и держит `SubscribeNotifications` стрим для клиента.
- **hoopctl** — CLI с командами `register`, `login`, `whoami`, `match …`, `leaderboard`, `notify watch`.

Аутентификация — JWT HS256, секрет шарится между сервисами, валидируется локально в interceptor-е. Это сознательное упрощение: централизация валидации через AuthService.RPC дала бы один лишний хоп и единую точку отказа, при этом в монорепо у нас единый секрет — компромисс описан в `docs/ARCHITECTURE.md`.

## Архитектура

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

`docs/ARCHITECTURE.md` объясняет, почему сервис-к-сервису через Kafka, а не только через прямые gRPC вызовы, и зачем `processed_events`.

## Локальный запуск через compose

```bash
cd backend
make infra-stack-up        # postgres + kafka + redis + 4 сервиса
docker compose -f deploy/docker-compose.yml ps   # должны быть healthy
bash scripts/e2e-smoke.sh  # register → create → join → submit → confirm
```

Если просто хочется поднять зависимости, а сервисы запускать из `go run`:

```bash
make infra-up              # postgres + kafka + redis
make migrate-up            # накатить миграции
make run-auth              # в отдельных терминалах
make run-rating
make run-notif
make run-match
```

После этого работает `make cli ARGS="..."`.

## Kubernetes (kind)

Цель `make k8s-up` сама поднимет kind-кластер, соберёт образы, загрузит их в кластер и применит Kustomize-overlay:

```bash
make kind-up
make k8s-up
kubectl -n hoopmatch wait --for=condition=ready pod --all --timeout=180s
kubectl -n hoopmatch port-forward svc/auth 50051:50051
```

Параллельно есть скелет Helm-чарта в `deploy/k8s/helm/hoopmatch/` — `helm template` рендерит те же ресурсы. Manifests прошли `kubectl kustomize` и `helm lint`; полноценный сценарий с kind-кластером описан в `docs/ARCHITECTURE.md`.

## Тесты

```bash
make test            # unit, race detector, coverage
make test-integration  # репозиторные тесты через testcontainers (требует Docker)
```

Покрытие на момент коммита: ELO-математика и hub-ы тестируются по property-инвариантам и через concurrent-тесты с race detector-ом; auth/match/rating сервисы — на моках через `go.uber.org/mock`; gRPC handler-ы — через bufconn.

Интеграционные тесты (репозитории) включаются переменной `INTEGRATION=1` — они поднимают эфемерный Postgres через testcontainers-go, поэтому не запускаются в обычном `go test ./...`.

## Что упрощено

Чтобы оставаться в рамках pet-проекта и одного коммита:

- KRaft Kafka в один брокер, ZooKeeper не используется.
- Никакого TLS между сервисами в dev (`grpc.WithTransportCredentials(insecure.NewCredentials())`). В prod подключается mTLS на стороне service mesh.
- `JWT_SECRET` лежит в k8s Secret в plain text — для prod нужен sealed-secrets / External Secrets / Vault.
- Notification держит подписки в памяти. Один pod — один источник. Для multi-replica развёртывания нужен либо Redis pub/sub, либо sticky LB / consistent hashing.
- ELO считается простой формулой K=32 без отдельных коэффициентов по формату. Стартовый рейтинг = 1200.

## Структура

```
backend/
├── api/proto/                # 5 .proto файлов (auth, match, rating, notification, common)
├── gen/go/                   # сгенерированный gRPC код
├── cmd/                      # точки входа сервисов и CLI
├── internal/{auth,match,rating,notification}
│   └── {repository,service,transport,kafka,...}/
├── pkg/                      # общие пакеты (auth, kafka, postgres, grpcx, observability)
├── migrations/               # уже не используется — миграции лежат внутри internal/<svc>/migrations
├── deploy/
│   ├── docker/Dockerfile     # multi-stage distroless, ARG SERVICE
│   ├── docker-compose.yml
│   └── k8s/{base,overlays,helm}
└── docs/                     # BUSINESS, ARCHITECTURE, API
```

`internal/<svc>/migrations/` и `embed.FS` означают, что миграции едут вместе с бинарником, и сервис накатывает их сам при старте — отдельная init-контейнерная пляска не нужна.

## Команды, которыми я пользовался чаще всего

```bash
make proto             # перегенерировать pb.go
make build && make test
make infra-stack-up    # полный compose
make cli ARGS="match watch --match-id <id>"
bash scripts/e2e-smoke.sh
```

Документация:

- [docs/BUSINESS.md](docs/BUSINESS.md) — продуктовая сторона, флоу, edge-cases.
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — почему так, какие альтернативы рассматривал, что упростил.
- [docs/API.md](docs/API.md) — справочник RPC: сигнатуры, auth, коды ошибок.
