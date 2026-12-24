# ratelimit

Ограничение частоты запросов на Go: один общий лимит на все реплики сервиса через Redis, с понятным поведением при его отказе. Каждая гарантия ниже проверена тестом, а главные ещё и в кластере Kubernetes, где поды добавляются, исчезают и обновляются под нагрузкой.

```mermaid
flowchart LR
    client([Клиент]) --> mw
    subgraph pod["под (их несколько)"]
        mw[HTTP / gRPC<br/>middleware] --> deny{клиенту уже<br/>велели ждать?}
        deny -->|да| refuse[429]
        deny -->|нет| ask[запрос в Redis,<br/>до 50 мс]
        ask -.->|нет ответа| local[доля лимита<br/>в памяти или отказ]
    end
    ask <-->|Lua-скрипт GCRA| redis[(Redis)]
```

## Использование

```go
client := redis.NewClient(&redis.Options{
    Addr:                  "localhost:6379",
    MaxRetries:            -1,   // повтор засчитал бы событие дважды
    ContextTimeoutEnabled: true, // иначе зависший Redis задержит каждый запрос
})
store, err := ratelimit.NewRedis(client, ratelimit.RedisOptions{})

api, err := ratelimit.New(store, ratelimit.Policy{
    Name:     "api",
    Limit:    ratelimit.PerSecond(100, 200), // в среднем 100 в секунду, до 200 сразу
    Fallback: ratelimit.LocalShare(10),      // без Redis каждый из 10 подов держит 1/10
})
login, err := ratelimit.New(store, ratelimit.Policy{
    Name:     "login",
    Limit:    ratelimit.PerMinute(5, 5),
    Fallback: ratelimit.Refuse(), // без Redis пароли не проверяем
})

mux.Handle("GET /orders", httplimit.New(api, httplimit.Header("X-Api-Key"))(orders))
mux.Handle("POST /login", httplimit.New(login, httplimit.RemoteIP)(signIn))
```

Для одного процесса хватит `ratelimit.NewMemory(100_000)` вместо Redis.

| Пакет | Что внутри |
|---|---|
| `ratelimit` | лимиты, политики, хранилища в памяти и в Redis |
| `ratelimit/httplimit` | middleware: 429, `Retry-After`, по желанию заголовки `RateLimit` (черновик IETF); клиент по IP, заголовку или `X-Forwarded-For` от доверенных прокси |
| `ratelimit/grpclimit` | interceptors: `RESOURCE_EXHAUSTED` с `RetryInfo`; отдельный модуль, чтобы не тянуть gRPC всем |
| `ratelimit/metrics` | метрики Prometheus |

Новый лимит стоит сначала включить с `Observe: true`: метрики покажут, кого он отклонил бы, но запросы пройдут.

## Гарантии

| Гарантия | За счёт чего | Проверка |
|---|---|---|
| За любое время T проходит не больше `Burst + Rate × T` | GCRA в целых числах | `FuzzGCRA`, `TestMemoryKeepsTheLimitUnderConcurrency` |
| Лимит общий для всех реплик | атомарный скрипт, часы Redis | `TestReplicasShareOneLimit`, e2e 1 |
| Выкатка и масштабирование лимит не меняют и запросов не теряют | в подах нет состояния, которое нужно сохранить | e2e 2 и 3 |
| Память и Redis решают одинаково | одни и те же вычисления | `TestScriptDecidesLikeGCRA` |
| Работает в Redis Cluster и переживает потерю мастера | один ключ на решение, обновление карты кластера после сбоев | `TestClusterKeepsTheLimitAndSurvivesLosingAMaster` |
| Потерянный ответ не засчитывает событие дважды | никаких повторов | `TestLostReplyCountsOnce`, `TestNewRedisRefusesUnsafeClients` |
| Зависший Redis не вешает сервис | таймаут, пауза, предел одновременных обращений | `TestFrozenRedisDelaysOnlyAFewRequests`, `TestUnreachableClusterDelaysOnlyAFewRequests`, `TestRequestsDoNotQueueUpForASlowRedis`, e2e 4 |
| Клиент сверх лимита не нагружает Redis | отказ запоминается в поде до названного Redis срока | `TestDenyCacheChangesNoDecision` |
| Память ограничена | в таблицах не больше `WithLocalKeys` | `TestMemoryDoesNotGrowWithTheNumberOfKeys` |
| Новое соединение не даёт нового лимита | порт в ключ не входит, IPv6 считается по сети /64 | `TestNewConnectionsDoNotGetANewLimit`, `TestClients` |

Подробности и отвергнутые варианты: [docs/adr](docs/adr).

## Ограничения

- **Сбой Redis может пропустить лишнее.** Переход на запасной вариант и обратно начинает счёт заново: до двух лишних `Burst` за сбой. Потеря мастера в кластере – до одного.
- **`LocalShare(n)` держит лимит, только пока подов не больше n.** Учитывайте лишний под при выкатке. Если балансировка неравномерна, клиент получит меньше лимита.
- **Очень горячий клиент упирается в один узел Redis.** Помогает `Policy.Lease`, но тогда лимит можно превысить: на `поды × (Lease - 1)` событий.
- **Кластерный клиент go-redis иногда повторяет запрос сам.** Лимит от этого только строже.
- **Память процесса конечна.** Если клиентов больше, чем `WithLocalKeys` (100 000), забываются те, чей лимит почти восстановился. Для кэша отказов это только лишний запрос в Redis, а для `NewMemory` и `LocalShare` – шанс начать лимит заново.
- **`httplimit.Header` верит заголовку.** Проверяйте ключ до лимита, иначе выдуманные ключи дадут новый лимит на каждый запрос.
- Отдельного сервиса лимитов здесь нет: если ваши сервисы на разных языках, посмотрите на [envoyproxy/ratelimit](https://github.com/envoyproxy/ratelimit).

## Что будет при сбое

| Сбой | Поведение |
|---|---|
| Redis недоступен или завис | решает запасной вариант политики; раз в секунду Redis спрашивает один запрос; алерт `RateLimitWithoutRedis` |
| Redis вернулся пустым | поды возвращаются к общему лимиту в пределах секунды |
| Redis тормозит | до 50 мс ждём, дальше запасной вариант; алерт `RateLimitSlow` |
| Под упал | теряются только его кэш отказов и нерастраченная аренда |

Что делать по каждому алерту: [docs/runbook.md](docs/runbook.md).

Так выглядит потеря Redis на дашборде: запросы продолжают обслуживаться, решения принимают сами поды.

![Дашборд Grafana во время сбоя Redis](docs/dashboard.png)

## Производительность

Три пода демо и один Redis в кластере из трёх узлов по 2 CPU, всё вместе с генератором нагрузки k6 на одном MacBook (M2 Pro, 10 ядер). Один клиент, лимит, до которого он не доходит:

| Режим | Отвечено в секунду, максимум | p50 / p99 при 8 000/с | CPU пода на запрос | CPU Redis на запрос |
|---|---|---|---|---|
| без лимитера | 27 000 | 0,14 / 3,1 мс | 50 мкс | – |
| точный лимит, каждый запрос через Redis | 22 000 | 0,32 / 3,9 мс | 77 мкс | 23 мкс |
| аренда пачками по 1000 | 25 000 | 0,16 / 4,1 мс | 54 мкс | 0,3 мкс |

Предел здесь задаёт сам стенд: без лимитера он упирается почти там же. Redis при 22 000/с занимал около половины ядра, значит, одного узла хватит примерно на 40 000 решений в секунду (это расчёт, не замер). Отказ из кэша стоит столько же, сколько аренда: Redis в нём не участвует.

Без сети одно решение в памяти занимает 80–150 нс. Повторить замеры: `make up capacity`, `make bench`.

## Запуск

Нужны Docker, `kubectl` и Go 1.27.

```bash
make up      # кластер kind с демо, Prometheus и Grafana; команды для доступа будут в конце
make e2e     # сценарии ниже
make down
```

На Mac кластер можно поднять в [apple/container](https://github.com/apple/container): добавьте `CLUSTER=apple`. Скрипты работают со своим kubeconfig и чужих кластеров не видят.

`make e2e` шлёт от одного клиента 500 запросов в секунду при лимите 100 и сверяет, сколько прошло, с границей `Burst + Rate × T`:

| Сценарий | Прошло | Граница | Ошибок |
|---|---|---|---|
| 1. Три пода, 20 с | 2049 | 2050 | 0 |
| 2. Подов становится 6, затем 2, 40 с | 4050 | 4050 | 0 |
| 3. Выкатка новой версии под нагрузкой, 40 с | 4049 | 4050 | 0 |
| 4. Redis исчезает на 15 с и возвращается пустым, 40 с | 2851 | 4051 + 200 | 0 |

В четвёртом прошло меньше: без Redis три пода держат 3/10 лимита, потому что `MAX_REPLICAS=10`.

Остальное: `make test` (нужен Docker), `make fuzz`, `make bench`, `make lint`, `make vuln`, `make alerts`.

### Настройка демо

| Переменная | Значение |
|---|---|
| `REDIS_URL` | `redis://…` или `rediss://пользователь:пароль@хост:6379` с TLS |
| `RATE`, `BURST` | лимит на клиента в секунду, по умолчанию 100 |
| `LEASE` | размер пачки для `/leased`, по умолчанию 10 |
| `MAX_REPLICAS` | сколько подов бывает одновременно, вместе с лишним при выкатке |
| `HTTP_ADDR`, `GRPC_ADDR`, `ADMIN_ADDR` | адреса; на последнем метрики и `/healthz`, наружу его не открывайте |

### Redis в production

Отдельный инстанс или кластер, TLS и пароль. Политика вытеснения `volatile-ttl`: ключи живут не дольше, чем восстанавливается лимит, и при нехватке памяти первыми уйдут почти восстановленные. Персистентность не нужна. В Redis Cluster поставьте `cluster-require-full-coverage no`, иначе потеря одного мастера на время остановит все шарды. Пользователю Redis достаточно команд `EVALSHA`, `EVAL`, `GET`, `SET`, `TIME` на ключи `<политика>:*` (`TestDocumentedPermissionsAreEnough`). Пример манифестов: `deploy/k8s/overlays/production`.
