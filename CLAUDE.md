# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## State of the project

Media Vault collects media from many sources (Telegram, phones and so on) into one central store. Implementation follows `ROADMAP.md`: it lists the steps in order, what each step must deliver and when it counts as done, and its section «Состояние» shows which steps are finished. Steps from 2.4 on are split into lettered sub-steps (2.4а, 2.4б, …): one sub-step is one working session and one change of 300–500 lines of code, tests and docs not counted (its section «Размер изменения» says how to count). Service code appears under `services/` as steps are completed.

This directory is the repository root (origin `Anton-2228/Media-vault` on GitHub). The design lives in two files:

- `docs/Initial_desctiption_system.txt` is the specification, written in Russian. It is the source of truth for every design decision. The typo in the filename is its real name.
- `services/likec4/architecture/media-vault.c4` is a LikeC4 model of the same design. Its element and relationship descriptions restate the spec in short form.

Every service is autonomous: its directory under `services/` must build, pass its tests and start after being copied into an empty repository, so it has no paths outside itself and shares no Python package with other services. The full rules are in `ROADMAP.md`, section «Правила автономности».

## Commands

Run from the repository root:

- `docker compose up -d` starts the whole system. The root `docker-compose.yml` only includes the `services/<name>/compose.yaml` files, and each of those also starts on its own.
- `docker compose up -d likec4` serves only the diagrams, at http://127.0.0.1:5173 with live reload.
- `docker compose run --rm likec4 validate` checks the `.c4` model for syntax and semantic errors. Run it after every edit of the model.

Run from a service directory, for example `services/wrapper/`:

- `uv run pytest` runs the tests of that service; `uv run pytest tests/test_steps.py -k out_of_order` runs one. Tests that need a database start a real PostgreSQL through testcontainers, so Docker must be running.
- `uv run ruff check` and `uv run ruff format` lint and format.
- The `README.md` of a service lists its environment variables, the ways to start it and its contracts: endpoint paths, field names, response codes.

## Working with the spec

- The spec is too large for one default `Read`. Grep for the uppercase section heading, then read from that line. Sections refer to each other by heading (`см. раздел "ОПЕРАЦИИ"`).
- A design change goes into both files in the same commit. Almost every commit in the history touches both.
- One rule is usually stated in several sections: the service's entry under `МИКРОСЕРВИСЫ`, the flow section, `ОПЕРАЦИИ`, `ФОНОВЫЕ ЗАДАЧИ`, `НАБЛЮДАЕМОСТЬ`. Grep for the term and update every place, or the spec will contradict itself.
- Spec and diagram text stay in Russian. Commit messages are in English.
- Code comments and docstrings are written in Russian, in every file including `Dockerfile`, `compose.yaml` and `pyproject.toml`. Identifiers stay English.

Section headings, in order:

| Heading | Covers |
|---|---|
| `МИКРОСЕРВИСЫ, ИЗ КОТОРЫХ СОСТОИТ ПРОЕКТ` | Each component's responsibility; the wrapper's transactional primitives |
| `АВТОРИЗАЦИЯ` | Registration by application with admin approval, bearer tokens, blocking, revocation |
| `ОПЕРАЦИИ` | The saga: state machine and owners, timeouts, step idempotency, Kafka handling, operation ids issued in advance, name reservation, file locks, operation trash, rollback |
| `ОТПРАВКА ФАЙЛОВ ...` | Upload flow, storage layout, metadata json format |
| `ИНДЕКС МЕТАИНФОРМАЦИИ` | The PostgreSQL index, its rebuild, `custom` namespaces and key authorship |
| `ПОЛУЧЕНИЕ ФАЙЛОВ ...` | Metadata query, download, source listing, filters |
| `РЕДАКТИРОВАНИЕ ФАЙЛОВ ...` | File replacement and metadata change, step by step |
| `УДАЛЕНИЕ ФАЙЛОВ ...` | Atomic deletion of a file list |
| `ПОДПИСКА НА ИЗМЕНЕНИЯ ...`, `ДОСТАВКА УВЕДОМЛЕНИЙ` | Subscriptions, WebSocket delivery with acknowledgement and retries |
| `ФОНОВЫЕ ЗАДАЧИ` | Celery rules and the task list per service |
| `НАБЛЮДАЕМОСТЬ` | Log levels, metrics per service, required alerts |
| `TLS И ЛИМИТЫ GATEWAY` | Rate limits, body size limits, which limits the gateway cannot enforce |
| `ДОВЕРИЕ МЕЖДУ ВНУТРЕННИМИ СЕРВИСАМИ`, `ПОЛИТИКА ДОСТУПА К ФАЙЛАМ` | What is deliberately not implemented yet |
| `ПРАВИЛА ИЗМЕНЕНИЯ СИСТЕМЫ` | Additive-only contracts, schema migrations, where new data lives, wrapper primitive evolution, cross-service reads |
| `ВОССТАНОВЛЕНИЕ БАЗ ДАННЫХ` | Per-database restore, replay from neighbours, id rules, the `auth` recovery mode |
| `ОБЩИЕ ПОЛОЖЕНИЯ СИСТЕМЫ` | Language, deployment and code-structure requirements |

Vocabulary that is easy to misread:

- `сервис-пользователь` is an external registered client service, not a human. The only human is the administrator.
- `база знаний` is the file storage and PostgreSQL together. `сервис-обертка` without qualification always means the single wrapper service over it.
- `блокировка файла` is the lock a mutating operation holds on a file id. `блокировка сервиса-пользователя` is the administrator's block of a client. The two are unrelated.
- The identifiers in the `.c4` model (`wrapper`, `access`, `processing`, `auth`, `subscriptions`, `notifier`, `adminUi`) are the English names of the services and are used below.

## Architecture: the rules everything else follows from

**One door to the knowledge base, one PostgreSQL per service.** There is no shared database. `wrapper` is the only service that touches the file storage (Seafile, hidden behind an interface so it can be replaced) and the knowledge base PostgreSQL: operations and steps, operation ids issued in advance, name reservations, file locks, one-time tokens, metadata index, change history. `auth`, `subscriptions` and `notifier` each own a separate PostgreSQL instance that only they touch, through SQLAlchemy; nobody reads another service's database, and there are no cross-database keys or transactions. `access` and `processing` have no database and reach the knowledge base over HTTP through `wrapper`. No caller can hold a database transaction across HTTP calls, so one transaction is one `wrapper` endpoint. Anything that must be atomic is a single primitive: create an operation together with its name reservations and file locks, compare-and-set a state, add a step only if the operation is in a given state and the step number is the next one. Checking in one call and writing in another is forbidden. `wrapper` provides primitives and makes no decisions; it only refuses a transition the state machine does not have for the operation's type (`services/wrapper/src/wrapper/database/state_machine.py`). The list of primitives is open and grows by the same rule. Creating primitives take an id supplied by the caller, so a retried call returns the existing entity.

**Every interaction with the file storage is an operation.** This includes reads: metadata query, source listing, download. An operation is a saga record in PostgreSQL and the only source of an action's parameters. Kafka messages carry the operation id and the state at send time, nothing else. The headers the gateway adds on upload and download come from the operation. Parameters a client sends after creating the operation are ignored. A mutating operation (upload, replacement, metadata change, deletion) is created with an id the client requested beforehand: `access` stores issued ids in the knowledge base, the creating primitive consumes the id in its own transaction and refuses an id that was not issued to that client, and a repeated create request with the same id returns the existing operation.

**One owner per state.** Two services write an operation. `access` decides: it creates the operation, completes it, decides on rollback and rolls back its own PostgreSQL changes. `processing` executes file steps and their compensation, only on command. Each state has exactly one owner, and only the owner may add steps or change the state. Transitions are compare-and-set on state and version. Steps are an append-only table. A receiver drops a Kafka message if the operation is no longer in the state recorded in the message. A state change and the Kafka send that follows it are two actions, so no transition may depend on that message arriving: Kafka only speeds a transition up, and a periodic task of `access` that looks at the state and the time spent in it guarantees it. For the same reason every operation in `создана` has a deadline, including the types that normally leave that state within the creating request.

**Idempotent steps and the operation trash.** Kafka delivers at least once and `processing` resumes from the first unrecorded step, so every step checks the actual storage state before acting. A step that destroys data first moves the old file and its json into `trash/<operation id>/`. Rollback restores from there. The trash is deleted after the operation completes, and that cleanup is not a step of the operation. After a Kafka rebalance two `processing` instances can hold the same job, so steps are numbered and only one executor can record a given step: the one that is refused stops, and so does an instance whose partition is revoked. `wrapper` checks the operation state and step number right before every file action of a step. The storage being unavailable is not a step error: `processing` stops the job without changing the state, `access` resends it later, and only rollback attempts that ended in a step error count towards `требует вмешательства`.

**Where the truth lives.** The json metadata files in the file storage are the source of truth for metadata. PostgreSQL holds a derived index that can be rebuilt by scanning `metadata/`. Whether a file name is taken is decided only by PostgreSQL (the reservation table and the index share a unique constraint on source path plus name), never by asking the storage. Whether a file is being changed is decided by the file lock table (unique on file id): every mutating operation, upload included, locks its files in the transaction that creates it, and deletion also reserves the names of its files until it ends. Index checks (name is free, file exists) run in that same transaction after the inserts, never before. Reads take no locks and do not read a locked file. Clients are identified everywhere by their immutable id, never by name: a name can be reused after revocation.

**The edge.** The gateway is Envoy Gateway: configuration only, no code. It delegates checks through ext_authz, bearer tokens to `auth` and one-time upload and download tokens to `access`. One-time tokens are signed with a key only `access` holds, so a made-up token is rejected there without a database query. Internal services trust the headers the gateway sets. There is no authorization between internal services and no file access policy yet; the policy check in `access` must be a separate module with one interface that currently always allows. Source elements and file names become storage paths, so `access` validates them and normalises them to NFC before creating the operation.

**Asynchronous work.** Kafka is internal only, and the partition key is the operation id. The flows are `access` → `processing` (jobs), `processing` → `access` (results), `access` → `subscriptions` (change events, only for operations that succeeded; published right before the transition to the final state, so a crash republishes the event instead of losing it), `subscriptions` → `notifier`. All periodic and deferred work is Celery with Redis as broker. Retries are scheduled by a "next attempt time" column in PostgreSQL and a periodic task, not by Celery countdown. Redis holds no system data. A WebSocket lives in the memory of the `notifier` instance that accepted it, so the Kafka consumer and the Celery task never deliver: they publish a Redis pub/sub signal carrying a client id, and the instance that holds the socket claims the notification with a conditional UPDATE in its database.

## Implementation requirements stated by the spec

- Every own service is Python with FastAPI. The only other code is the React frontend of the admin service.
- PostgreSQL is accessed through SQLAlchemy ORM in every service that owns a database (`wrapper`, `auth`, `subscriptions`, `notifier`). Each PostgreSQL entity has three classes: a DTO, an ORM model and a mapper between them.
- OOP and SOLID are explicit requirements.
- The system deploys to Kubernetes. Manifests, including the Envoy Gateway configuration, live next to the code, and settings come from ConfigMap and Secret. Every service must also start as a plain Python application configured from environment variables, with no Kubernetes.
- Every service writes json logs to stdout, with the operation id and client id in every related record, and exposes `/metrics` for Prometheus. Secrets and tokens never appear in logs or URLs.
