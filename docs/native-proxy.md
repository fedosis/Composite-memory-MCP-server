# CMMS native proxy (AF_UNIX)

Локальный транспорт CMMS: один процесс-владелец держит стор и единственный
AF_UNIX сокет, клиенты (Hermes-плагин `memory_server_proxy`) ходят в него
короткими сессиями. MCP stdio остаётся отдельным транспортом и с native-режимом
на одном `data_root` не совмещается.

## Архитектура

Три роли, три разных процесса:

- **owner** — процесс `native-serve`. Валидирует service JSON, провижинит
  `store_id`, берёт root-lock на `data_root`, слушает AF_UNIX сокет (mode 0600
  внутри каталога 0700), поднимает backend (`HermesProvider`) и обслуживает
  запросы. Ровно один owner на один `data_root`.
- **service** — сам сервисный цикл: список состояний `STARTING → READY →
  CLOSING → CLOSED`, отдельно `FAILED_CLOSING`. В `READY` на каждое соединение
  проверяется peer credential (`SO_PEERCRED`), затем принимается hello-кадр и
  один запрос.
- **client** — плагин `memory_server_proxy`: `connect → hello → op → response →
  close` на каждый вызов инструмента. Плагин stdlib-only, backend не импортирует,
  знает только путь к сокету и ожидаемый `store_id` из sidecar.

Кадр wire v1: 4-байтовый big-endian заголовок длины + JSON-объект. Hello
несёт `v`, `op="hello"`, `correlation_id` и вложенный `payload` с
`schema_hash`, `store_id`, `claimed_home`; ответ содержит `v`, `ok`,
`correlation_id` (echo), `state`, `store_id`, `epoch`, `schema_hash`.
Readiness = `state == "READY"` **и** совпадение `store_id` **и** совпадение
`schema_hash` с канонической схемой v1 **и** canonical UUID4 `epoch`.

## Service JSON

Один операторский файл, mode 0600, владелец — тот же UID, что у сервиса.
Полный валидный пример: `docs/examples/native-service.json`.

Обязательные ключи: `version` (строго `1`), `data_root`,
`storage_context_home`, `socket_path`, `allow_homes`, `backend`.
Опциональные: `store_id` (канонический UUIDv4; провижинится один раз),
`limits`.

Ограничения схемы:

- `data_root` и `storage_context_home` — абсолютные пути, `data_root` не `/` и не
  домашний каталог; `db_url`/`lancedb_path`/`graph_snapshot_path` обязаны лежать
  под `data_root`;
- `socket_path` — абсолютный, ≤ 107 байт, родительский каталог существует, не
  symlink, mode 0700, владелец — euid сервиса;
- `allow_homes` — непустой список существующих абсолютных каталогов; клиент с
  `claimed_home` вне списка получает `E_PROFILE_DENIED`;
- `backend.storage_mode` — только `shared`; `vector_backend` — `lancedb` или
  `qdrant`; `extraction_mode` — `llm` или `none`.

Секретов в файле нет: креды экстрактора передаются только через
`EnvironmentFile=` systemd (0600).

## Команды CLI

```
memory-server native-provision --config /srv/cmms/service.json
memory-server native-serve     --config /srv/cmms/service.json
memory-server native-status    --config /srv/cmms/service.json
memory-server install-hermes-proxy --hermes-home "$HERMES_HOME" \
    --socket /run/cmms-native/memory.sock \
    --expected-store-id <uuid> [--activate] [--dry-run] [--uninstall]
```

Те же команды доступны как `python -m memory_server.native.cli` (этим пользуется
`scripts/install-proxy-plugin.sh`).

- `native-provision` печатает `{"path": ..., "store_id": ...}`; повторный запуск
  ничего не меняет и печатает тот же `store_id`.
- `native-serve` — блокирующий цикл сервиса; останавливается по SIGTERM/SIGINT.
- `native-status` делает hello и печатает `state`/`store_id`/`epoch`/`schema_hash`.
- `install-hermes-proxy` копирует `plugin-dist/memory_server_proxy/` в
  `$HERMES_HOME/plugins/memory_server_proxy/` (пофайлово, без `__pycache__`),
  пишет sidecar `$HERMES_HOME/memory_server_proxy.json` (0600, атомарно) и
  печатает JSON-результат. `--activate` дополнительно ставит
  `memory.provider: memory_server_proxy` в `config.yaml` (перед этим —
  `config.yaml.bak-<UTC>`). `--dry-run` печатает план (`would_write`) и не пишет
  ничего. `--uninstall` удаляет только `plugins/memory_server_proxy/` и sidecar.

## Коды выхода

| код | значение |
|-----|----------|
| 0 | успех |
| 2 | ошибка конфигурации или сервис недоступен (`E_CONFIG_*`, `E_STORE_ID`, `E_LAYOUT_MISMATCH`, `E_UNAVAILABLE`, отказ hello) |
| 3 | `FAILED_CLOSING`: shutdown не закрыл lock/сокет |
| 4 | путь сокета занят (`E_STALE_SOCKET`, `FileExistsError`) |
| 5 | второй владелец (`E_LOCK`, `StorageOwnershipError`) |

## Runbook

Запуск и остановка (systemd; пример юнита — `docs/examples/memory-server-native.service`):

```
systemctl start memory-server-native
systemctl status memory-server-native
memory-server native-status --config /srv/cmms/service.json
systemctl stop memory-server-native
```

Проверка «жив ли» и совпадает ли он с конфигом: `native-status`. Код 0 — сервис
`READY`, `store_id` и `schema_hash` совпадают. Код 2 — недоступен или конфиг не
совпадает (текст кода в stderr). Код 3 — предыдущая остановка была грязной.

Stale socket (код 4, в stderr `E_STALE_SOCKET`):

1. убедиться, что процесс сервиса не запущен (`systemctl status`,
   `pgrep -f "native-serve"`);
2. убедиться, что нет держателя root-lock: команда
   `flock -n "$DATA_ROOT/.cmms-storage.lock" -c true` обязана завершиться
   успешно; если `flock -n` не берёт lock, другой процесс всё ещё владеет
   стором — удалять pathname нельзя, откажись с объяснением;
3. удалить **только** файл сокета из `socket_path` (каталог 0700, владелец —
   сервисный UID);
4. запустить сервис заново и проверить `native-status`.

FAILED_CLOSING (код 3):

1. `RestartPreventExitStatus=3` не даёт systemd крутить рестарты;
2. посмотреть лог сервиса — код причины в отчёте shutdown
   (`E_RUNTIME_CLEANUP_FAILED`, `E_RUNTIME_FLUSH_FAILED`, удержанный lock);
3. убедиться, что lock `data_root/.cmms-storage.lock` не удерживается другим
   процессом;
4. устранить причину и запустить сервис; сокет при FAILED_CLOSING сохраняется
   намеренно — см. пункт про stale socket.

Второй владелец (код 5): уже есть процесс на этом `data_root`. Остановить его,
дождаться снятия lock, повторить запуск. Параллельный `native-serve` и MCP stdio
на одном `data_root` запрещён.

## Обновление CMMS независимо от Hermes Gateway

В native/proxy-архитектуре backend CMMS работает в отдельном процессе, а
`memory_server_proxy` открывает новое соединение на каждый вызов. Поэтому
обновление **только backend CMMS** не требует перезапуска Hermes Gateway, если:

- код загруженного в Hermes плагина-прокси и его конфигурация не меняются;
- сохраняются путь сокета и ожидаемый `store_id`;
- клиент и новый сервис используют совместимые wire-протокол и `schema_hash`.

Перезапускается только сервис CMMS. Во время его остановки операции памяти
могут завершаться ошибкой недоступности; это не бесшовная миграция и не гарантия
сохранения запросов, находившихся в работе. Не повторяйте автоматически мутации
с неопределённым исходом. После запуска проверьте `native-status` (`READY`,
ожидаемые `store_id` и `schema_hash`) и реальное чтение через Hermes-прокси.
Новый `epoch` после перезапуска владельца нормален.

Если обновляется сам плагин-прокси, меняется его загруженная конфигурация или
несовместимо меняется протокол, требуется отдельное согласованное обновление
клиента; правило «gateway перезапускать не нужно» на такой случай не распространяется.
Один `native-status` не подтверждает работоспособность всего клиентского пути.

### Принятое размещение рабочей установки на локальном хосте

Для этой установки канонический каталог исходников и Python-окружения —
**`~/memory-server` (с дефисом)**. Все последующие развёртывания выполняются туда.
`~/memory_server` с подчёркиванием не является рабочим каталогом; сохранённая
старая копия может использоваться только для явно согласованного отката.
Имя импортируемого Python-пакета `memory_server` при этом не меняется.

Локальная конфигурация (не универсальные значения для других хостов):

| Назначение | Путь / имя |
|---|---|
| Исполняемый файл | `~/memory-server/.venv/bin/memory-server` |
| Пользовательский systemd-сервис | `cmms-native.service` |
| Конфигурация сервиса | `~/.hermes/native-proxy/service.json` |
| Данные | `~/.hermes/data` |
| Сокет | `~/.hermes/run/native.sock` |

Смена каталога кода не означает перенос данных или создание нового `store_id`.
Проверяйте текущую ревизию базы и требуемые миграции отдельно; не запускайте
`alembic upgrade` или `stamp` только из-за обновления кода.

Проверка локального сервиса после согласованного обновления:

```bash
systemctl --user status cmms-native.service
~/memory-server/.venv/bin/memory-server native-status \
    --config ~/.hermes/native-proxy/service.json
```

### Порядок развёртывания и отката на локальном хосте

Следующие действия относятся к согласованному обновлению существующего
`cmms-native.service`, а не к первичному provisioning нового хранилища.

1. Подготовить и проверить версию в отдельном рабочем checkout с временными
   данными. Зафиксировать коммит, результаты проверок и опубликовать именно эту
   версию; не развёртывать произвольный изменяемый HEAD.
2. Сверить текущую ревизию установленной базы с графом миграций новой версии.
   Граф можно проверить без открытия базы:
   `~/memory-server/.venv/bin/python -m alembic -c ~/memory-server/alembic.ini heads`.
   Если миграция необходима, сначала проверить её на согласованной резервной
   копии и отдельно подтвердить переход. Совпадение ревизий не требует
   `upgrade` или `stamp`. См. [ограничения миграций](../README.md#alembic-migrations).
3. До остановки проверить зависимости и доступность нужных пакетов. Сохранить
   старую версию кода и окружения для отката. Не обновлять in-place файлы
   импортированного backend, пока сервис работает: остановить его штатно через
   `systemctl --user stop cmms-native.service` и убедиться в завершении owner.
   При `FAILED_CLOSING` не запускать второго владельца — сначала устранить
   причину по runbook выше.
4. Пока owner остановлен, сохранить проверяемую резервную копию всего
   `~/.hermes/data` (SQLite и projections), service unit и несекретной
   конфигурации сервиса. Не заменять полную копию хранилища копированием одной
   активной SQLite-базы; не публиковать backup и секреты в Git.
5. Установить согласованный коммит и зависимости в **`~/memory-server`**.
   Не менять `data_root`, сокет, `store_id` или плагин-прокси только из-за
   обновления backend. Если менялся systemd unit, выполнить
   `systemctl --user daemon-reload`.
6. Запустить `systemctl --user start cmms-native.service`. Проверить состояние
   unit, `native-status` и реальное чтение через Hermes-прокси. Ожидаются `READY`,
   прежние `store_id`/`schema_hash` при совместимом обновлении и новый `epoch`.
   Проверить ревизию и целостность SQLite; сравнение количества строк — лишь
   дополнительный сигнал, а не доказательство неизменности всех данных.
7. При неуспехе остановить новую версию штатно. Если данные не мигрировали и
   совместимы со старым кодом, восстановить сохранённые код/окружение и unit,
   затем повторить проверки. Если требуется возврат данных, сохранить текущее
   состояние и восстанавливать **согласованную копию всего хранилища** только
   при остановленном owner. Обратная DDL-миграция не заменяет backup; восстановление
   старого snapshot может потерять записи, принятые после его создания.

Старый installer `scripts/install-hermes-provider.sh` обслуживает прежний
in-process путь и **не является способом обновления этой native-установки**.
Его `rsync` в Hermes venv, автоматические миграции и рестарт gateway не входят
в приведённую процедуру. См. [статус старого installer](../scripts/INSTALL-PROVIDER.md).

## Ограничения

- **same-UID**: сервис и клиенты обязаны работать под одним UID; разделения на
  отдельный сервисный UID в этом контракте нет.
- **Один `data_root` — один сервис**: второй `native-serve` на тот же стор
  завершается кодом 5.
- **MCP stdio несовместим** с одновременным native-сервисом на том же
  `data_root` (конкурентная запись).
- **SIGKILL** (и падение OOM) не даёт выполнить drain: теряется RAM-очередь
  writer'а и остаётся stale socket — ручная очистка по runbook.
- Клиент и сервис должны иметь одинаковую каноническую схему v1, иначе hello
  отклоняется с `E_SCHEMA`.
- `native-status` не заменяет health-check самого Hermes: он проверяет только
  канал и идентичность сервиса.

## Owner-решения O1–O10

| # | Решение |
|---|---------|
| O1 | Сервис и клиенты — под одним UID; отдельный сервисный UID не вводится (двусторонний peercred + parent 0700) |
| O2 | Каталог сокета 0700, `data_root` и `storage_context_home` 0700, `umask 077` при provisioning |
| O3 | `allow_homes` — явный список домашних каталогов профилей; изменение только правкой service JSON и рестартом; пустой список запрещён |
| O4 | Креды экстрактора — только через systemd `EnvironmentFile=` (0600), не в service JSON и не в конфиге профиля |
| O5 | `llm_base_url` — текущий провайдер, `extraction_mode=llm`; при отказе от egress — `none` |
| O6 | SIGTERM → pre-drain 8 с → `runtime.close` (≤30 с); `TimeoutStopSec=45`; `RestartPreventExitStatus=3`; SIGKILL = потеря RAM-очереди + stale socket |
| O7 | Один `data_root` — один сервис; параллельный MCP stdio запрещён и документируется |
| O8 | `data_root` вне home; sandbox systemd (NoNewPrivileges, PrivateTmp, ProtectSystem=strict, ProtectHome=read-only, ReadWritePaths, RestrictAddressFamilies=AF_UNIX); логи 0600 |
| O9 | Каталог плагина и sidecar принадлежат клиентскому UID, 0700/0600; проверяется sha256-манифест `plugin-dist`; чужой UID не имеет права записи |
| O10 | Provenance best-effort: `source`/`session_id` информационные, не аутентификация |

## Безопасность

- **Права**: service JSON 0600, каталог сокета 0700, сокет 0600, sidecar 0600,
  каталог плагина 0700, логи 0600. Все они принадлежат одному UID.
- **Peercred**: на каждом соединении ядро сообщает UID пира (`SO_PEERCRED`);
  чужой UID получает `E_PROFILE_DENIED` до чтения кадра. Это admission, а не
  аутентификация: same-UID процессы доверяют друг другу.
- **Атрибуция**: `source`, `session_id` и `claimed_home` контролируются
  клиентом и не служат доказательством авторства (O10).
- **Логи**: пишутся под сервисным UID с mode 0600; в них нет содержимого фактов,
  ключей и URL с креденшелами. Ограничения записи — `ProtectSystem`,
  `PrivateTmp`, `ReadWritePaths` (O8).
- **Секреты**: в service JSON, sidecar и документации секретов быть не должно;
  креды — только `EnvironmentFile=`.
