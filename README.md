# OraCache Loadgen

`storage-load` отправляет GET и PUT через Gateway или напрямую в тестовую группу хранения. Для готового кластера с Prometheus и Grafana см. [OraCache Playground](https://github.com/OraCache/playground).

**Запускай только на одноразовом стенде.** Генератор записывает данные и может вытеснить существующие ключи. Для каждого запуска он создаёт новый префикс ключей. Подключение к gRPC без TLS.

## Социальная сеть

В одном образе три независимых исполняемых файла. По умолчанию запускается прежний `/storage-load`. В [Playground](https://github.com/OraCache/playground) работают два отдельных контейнера:

- [`/users`](cmd/users/profiles.go) — HTTP-сервис профилей. Начни с `read` и `update`: `cacheEnabled` переключает обращения к OraCache. PostgreSQL остаётся источником данных. [HTTP и смена режима](cmd/users/main.go), [метрики](cmd/users/metrics.go) вынесены отдельно.
- [`/social-load`](cmd/social-load/main.go) — планировщик просмотров и редактирования профилей. Он обращается только к HTTP-сервису. `-mode=both` повторяет один план сначала напрямую, затем с кэшем. `-mode=direct` и `-mode=cache` запускают одну непрерывную фазу. Справка: `docker run --rm --entrypoint /social-load loadgen:local -help`.

Сервис предназначен только для закрытой сети учебного стенда. При запуске и при `POST /mode/direct` или `POST /mode/cache` он **очищает и заново заполняет `demo_profiles`** в `DEMO_DATABASE_URL`. Не подключай рабочую БД. Заголовок `X-User-ID` моделирует пользователя, а не проверяет его личность. Один процесс сериализует изменение профиля относительно его чтений. Это не распределённая блокировка и не атомарная транзакция между базой и кэшем.

`go test ./...` проверяет план нагрузки и обработчики. Для проверки записи, пропуска кэша, повторного чтения и отказа кэша задай `TEST_DATABASE_URL` одноразовой базы PostgreSQL. CI поднимает такую базу отдельно.

## С Docker

```sh
git clone https://github.com/OraCache/loadgen.git
cd loadgen
docker build -t loadgen:local .
docker run --rm loadgen:local -help
```

Если Playground работает в сети `playground_default`, запусти отдельный прогон из этой сети. Чтобы не смешивать нагрузки, сначала останови встроенный генератор командой `docker compose stop loadgen` в каталоге Playground.

```sh
docker run --rm --network playground_default loadgen:local \
  -gateway=api-gateway:28080 -keys=256 -read-rps=1000,2000 -step=20s
```

Имя сети зависит от имени Compose-проекта. Контейнер завершается после последней ступени. CI публикует `ghcr.io/oracache/loadgen` для `linux/amd64` и `linux/arm64`: `sha-<полный идентификатор коммита>`, `latest` для `main`, тег версии для `v*`.

## С Go

Для Gateway, который слушает на `127.0.0.1:38080` хоста:

```sh
go run ./cmd/storage-load -gateway=127.0.0.1:38080 -read-rps=1000 -step=20s
go test ./...
```

`-read-rps` задаёт список ступеней GET/с (20–10000, кратно 20). На каждые 20 чтений приходится одна запись. Размер значения — 10 КиБ. `-keys` задаёт число ключей (1–10000), `-step` — длительность ступени (1–60 целых секунд). `-metrics-listen=:9091` включает `/metrics` на время измерения.

В stdout идут строки JSON по операциям и ступеням. Сравни `target_rps`, `sent_rps` и `ok_rps`. В `outcomes` видны пропуски генератора, ошибки RPC и промахи кэша. Перцентили учитывают только успешные операции, задержка считается от запланированного момента отправки. Прогрев не входит в итоговые строки.

Код и тесты перенесены из [45d4254](https://github.com/OraCache/petruekhin-vibe/tree/45d4254/cmd/storage-load). Клиент Gateway импортируется из `github.com/OraCache/oracache/gen/gateway/v1`; версия контракта закреплена в `go.mod` отдельно от тестируемого сервера.
