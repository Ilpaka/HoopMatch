# HoopMatch — gRPC API reference

Все методы доступны через TCP gRPC, plaintext в dev, mTLS в production (вне scope этого коммита). Reflection (`grpcurl -plaintext <addr> list`) и health check (`grpc.health.v1.Health/Check`) включены на каждом сервисе.

Авторизация — `authorization: Bearer <jwt>` в metadata. Методы, помеченные «auth: нет», публичны (отсутствие токена не считается ошибкой).

## auth.v1.AuthService — порт 50051

### `Register(RegisterRequest) → RegisterResponse`
- **auth:** нет
- **что делает:** создаёт пользователя, сразу выпускает access-token (24h).
- **валидация:** email — RFC-парсинг, password ≥ 8 символов, display_name не пустой.
- **ошибки:**
  - `INVALID_ARGUMENT` — невалидный email / короткий пароль / пустой display_name.
  - `ALREADY_EXISTS` — email уже зарегистрирован.

### `Login(LoginRequest) → LoginResponse`
- **auth:** нет
- **что делает:** проверяет пароль bcrypt, выпускает токен.
- **ошибки:** `UNAUTHENTICATED` (обобщённый «invalid credentials» — не различаем «нет user» и «не тот пароль»).

### `ValidateToken(ValidateTokenRequest) → ValidateTokenResponse`
- **auth:** нет (специальный режим — клиент сам себя проверяет)
- **что делает:** валидирует токен. Ошибка валидации **не возвращается** как gRPC error; ответ `Valid: false`.

## match.v1.MatchService — порт 50052

`user_id` для всех методов берётся из JWT, не из запроса.

### `CreateMatch(CreateMatchRequest) → CreateMatchResponse`
- **auth:** да
- **что делает:** создаёт матч в статусе `CREATED`, создатель помещается в team A, публикует `match.created` в Kafka.
- **ошибки:** `INVALID_ARGUMENT` — неизвестный формат.

### `JoinMatch(JoinMatchRequest) → JoinMatchResponse`
- **auth:** да
- **что делает:** добавляет пользователя в одну из команд. preferred_team: 0 = auto (меньшую), 1 = A, 2 = B. Если выбранная команда заполнена — пробует вторую. При заполнении обеих — `FAILED_PRECONDITION`.
- **ошибки:** `NOT_FOUND` (нет матча), `FAILED_PRECONDITION` (не в `CREATED` / full), `FAILED_PRECONDITION` (`ErrConflict` — уже в матче).

### `SubmitResult(SubmitResultRequest) → SubmitResultResponse`
- **auth:** да
- **что делает:** игрок-участник отправляет счёт, статус → `RESULT_PENDING`, публикует `match.result_submitted`.
- **ошибки:** `INVALID_ARGUMENT` (отрицательный счёт), `PERMISSION_DENIED` (не участник), `FAILED_PRECONDITION` (матч не `ACTIVE`).

### `ConfirmResult(ConfirmResultRequest) → ConfirmResultResponse`
- **auth:** да
- **что делает:**
  - `confirmed=true` → матч → `COMPLETED`, синхронный вызов `RatingService.CalculateRating`, публикация `match.completed`.
  - `confirmed=false` → матч → `ACTIVE`.
- **ошибки:** `PERMISSION_DENIED` (submitter не может подтверждать сам / не участник), `FAILED_PRECONDITION` (не `RESULT_PENDING`).

### `GetMatch(GetMatchRequest) → GetMatchResponse`
- **auth:** да
- **ошибки:** `NOT_FOUND`.

### `ListMyMatches(ListMyMatchesRequest) → ListMyMatchesResponse`
- **auth:** да
- **что делает:** список матчей текущего пользователя, отсортированных по `created_at DESC`. `status_filter` (необязательно) сужает выборку.

## match.v1.MatchLiveService — порт 50052

### `WatchMatch(WatchMatchRequest) → stream MatchEvent` — server stream
- **auth:** да
- **что делает:** подписывает клиента на live-события матча. Стрим завершается, когда клиент отменяет контекст, либо когда сервер делает `CloseAll` (cancel/completed).
- **ошибки:** `INVALID_ARGUMENT` (пустой match_id).

### `SubmitEvents(stream PlayerEvent) → SubmitEventsResponse` — client stream
- **auth:** да
- **что делает:** принимает поток событий и публикует их в hub. На `EOF` со стороны клиента возвращает счёт принятых событий.
- **ошибки:** `INVALID_ARGUMENT` — match_id меняется в середине стрима.

### `LiveSession(stream PlayerEvent) ↔ stream MatchEvent` — bidirectional
- **auth:** да
- **что делает:** клиент шлёт PlayerEvent, параллельно получает MatchEvent (свои и чужие, потому что hub публикует всем подписчикам матча).
- **ошибки:** `INVALID_ARGUMENT` — отсутствует match_id в первом событии или меняется в потоке.

## rating.v1.RatingService — порт 50053

### `CalculateRating(CalculateRatingRequest) → CalculateRatingResponse`
- **auth:** да (в реальности internal-only, но мы оставляем единую аутентификацию)
- **что делает:** загружает рейтинги участников (создавая дефолт 1200 при необходимости), считает дельты по ELO, пишет в `player_ratings` и `rating_history` в одной транзакции, рассылает обновление подписчикам `WatchLeaderboard`.

### `GetLeaderboard(GetLeaderboardRequest) → GetLeaderboardResponse`
- **auth:** да
- **что делает:** топ-N игроков по рейтингу убыванием. `limit` ≤ 100, default 10.

### `WatchLeaderboard(WatchLeaderboardRequest) → stream LeaderboardUpdate` — server stream
- **auth:** да
- **что делает:** отправляет снапшот топ-10 после каждого пересчёта рейтинга.

## notification.v1.NotificationService — порт 50054

### `SendNotification(SendNotificationRequest) → SendNotificationResponse`
- **auth:** да (internal-only; в prod лучше прятать за NetworkPolicy)
- **что делает:** генерирует Notification (id, timestamp), пушит в in-memory hub.
- **ошибки:** `INVALID_ARGUMENT` (пустой user_id).

### `SubscribeNotifications(SubscribeNotificationsRequest) → stream Notification` — server stream
- **auth:** да
- **что делает:** возвращает поток уведомлений, адресованных текущему пользователю. Не возвращает «историю до подписки» — только новые.

## Kafka топики

### `hoopmatch.match.events`
JSON payload с полями `event_id`, `type`, `match_id`, и зависящими от типа `team_a`, `team_b`, `team_a_score`, `team_b_score`, `actor_user_id`.

| `event_type`                  | Кто публикует | Когда |
|-------------------------------|---------------|-------|
| `match.created`               | match | CreateMatch |
| `match.player_joined`         | match | JoinMatch |
| `match.started`               | match | JoinMatch завершил состав |
| `match.result_submitted`      | match | SubmitResult |
| `match.completed`             | match | ConfirmResult(confirmed=true) |
| `match.cancelled`             | match | (резерв: CancelMatch ещё не реализован) |

Подписчики:
- `rating-service` (на `match.completed`).
- `notification-service` (на started / result_submitted / completed / cancelled).

## Стандартные ошибки

| gRPC код | Когда |
|----------|-------|
| `INVALID_ARGUMENT` | валидация входа |
| `NOT_FOUND` | ресурс не найден |
| `ALREADY_EXISTS` | уникальность |
| `PERMISSION_DENIED` | не участник / запрещённый submitter |
| `UNAUTHENTICATED` | нет / невалидный токен |
| `FAILED_PRECONDITION` | состояние ресурса не допускает операцию |
| `INTERNAL` | всё остальное; детали скрыты от клиента |

## Health / Reflection / Metrics

- `grpc.health.v1.Health/Check` — на каждом сервисе.
- `grpc.reflection.v1.ServerReflection` — включена в dev.
- `/metrics` на side-port (9091-9094) — Prometheus метрики gRPC + runtime + process.
