# Шпаргалка к защите (Hotel Booking EDA)

## 0. Рассказ на 1 минуту

«Система бронирования отеля из четырёх микросервисов на Spring Boot. У каждого сервиса своя база PostgreSQL. Общаются они только событиями через Kafka-кластер из трёх брокеров. Бронь обрабатывается как сага: booking создаёт бронь → room резервирует номер → payment открывает платёж → гость платит → booking подтверждает бронь → notification уведомляет гостя. Если номеров нет или оплата не прошла, срабатывает компенсация. Запись в БД и событие сохраняются атомарно через transactional outbox, consumers идемпотентны. booking_db реплицируется на read-replica, таблица броней секционирована по дате заезда.»

## 1. Порядок демо (7–10 минут)

1. `docker compose up -d`, запустить 4 сервиса, открыть http://localhost:8080 и Kafka UI http://localhost:8090.
2. **Успешная бронь**: STANDARD → в карточке саги видно PENDING → номер зарезервирован → «Оплатить» → CONFIRMED → уведомление.
3. В Kafka UI показать топики: 3 партиции, Replication Factor 3, сообщения с key = bookingId и JSON-конвертом.
4. **Нет номеров**: дважды SUITE на одни и те же даты → вторая бронь REJECTED (люкс всего один).
5. **Компенсация**: новая бронь → «Отказ карты» → CANCELLED, в room-service статус RELEASED.
6. **Репликация**: панель «Репликация» (primary и replica, лаг в мс). `docker stop booking-db-replica` → таблица броней читается с `primary-fallback`. `docker start booking-db-replica` → снова с `replica`.
7. **Падение брокера**: `docker stop kafka-2`, сделать бронь, всё работает. `docker start kafka-2`.
8. **Сервис упал, ничего не потерялось**: остановить payment-service, сделать бронь, запустить → платёж появился.
9. **Kafka полностью упала**: `docker stop kafka-1 kafka-2 kafka-3`, сделать бронь → она сохранена, событие лежит в `outbox_events` с `published_at IS NULL`. Запустить Kafka → сага продолжилась.
10. **DLT**: в Kafka UI отправить в `booking.events` строку `hello` → сообщение ушло в `booking.events.DLT`.
11. **Секционирование**: http://localhost:8080/api/bookings/search?from=2027-01-01&to=2027-03-01&explain=true → в плане только `bookings_2027_h1`.

## 2. Вопросы и ответы по темам

### Foundations
- **Надёжность**: outbox (события не теряются), retry + DLT, репликация БД и Kafka, идемпотентность.
- **Масштабируемость**: партиции + consumer groups (можно запустить 3 экземпляра сервиса, и каждый возьмёт свою партицию), read-replica разгружает primary.
- **Поддерживаемость**: database-per-service, у каждого сервиса свой топик и своя схема, контракты событий версионируются.

### Data models & query languages
- Реляционная модель: `room_types` 1→N `rooms` 1→N `room_reservations`. Ограничения PK, FK, UNIQUE, CHECK.
- **Почему реляционная**: нужны транзакции, связи и сложные ограничения (нельзя пересекать даты).
- Где документная модель: событие в outbox хранится как **JSONB**, по нему можно делать запросы: `SELECT payload->>'eventType' FROM outbox_events`.
- Запросы: доступность номеров (`JOIN + GROUP BY + COUNT FILTER + NOT EXISTS` с пересечением диапазонов `&&`), статистика (`GROUP BY room_type, status`), JPQL с блокировкой в `PaymentRepository`.

### Storage & retrieval
- B-tree индексы: `status`, `lower(guest_name)`, `room_type`.
- Частичный индекс `WHERE published_at IS NULL`: relay быстро находит неотправленные события, индекс маленький.
- GiST-индекс под EXCLUDE-ограничением (для пересечения диапазонов дат).
- Партиции: запрос по `check_in` читает только нужные секции (partition pruning).

### Encoding & data formats
- Kafka: ключ — строка bookingId, значение — JSON-конверт `eventId, eventType, schemaVersion, occurredAt, source, bookingId, payload`.
- **Эволюция схемы**: новые поля добавляем как необязательные. Старые consumers игнорируют неизвестные поля (forward compatibility), новые consumers переживают отсутствие поля (backward compatibility). Ломающее изменение означает `schemaVersion = 2`.
- **Почему JSON, а не Avro/Protobuf**: читается глазами в Kafka UI и прост в отладке. Минусы: больше размер, нет обязательной схемы. В продакшене взяли бы Avro + Schema Registry с проверкой совместимости.
- Postgres хранит JSONB в бинарном виде, REST тоже работает на JSON.

### Replication
- **PostgreSQL**: physical streaming replication. Primary пишет WAL, реплика получает его по сети и применяет (hot standby, только чтение). Реплика создаётся через `pg_basebackup -R` (см. `db/replica-entrypoint.sh`).
- Асинхронная: запись не ждёт реплику, поэтому реплика может немного отставать (replication lag).
- Отсюда решение: `GET /api/bookings/{id}` читается с primary (**read-your-writes**), а списки и статистика с реплики.
- Если реплика упала, `ReadRouting` читает с primary.
- **Failover** (если упал primary): у нас ручной. В продакшене Patroni/repmgr выбирает нового лидера через консенсус (etcd/Raft) и делает `pg_promote()` на реплике.
- **Kafka**: у каждой партиции лидер и 2 фолловера на других брокерах (RF=3). `acks=all` + `min.insync.replicas=2` означает, что запись подтверждена, когда её получили минимум 2 брокера. Один брокер может упасть без потери данных и доступности.

### Partitioning
- **Kafka**: 3 партиции, партиция выбирается как `hash(key) % 3`, ключ = bookingId. Все события одной брони попадают в одну партицию, поэтому их **порядок сохраняется**. В consumer group 3 потока, по одному на партицию.
- Порядок гарантирован только внутри партиции и только внутри одного топика. Поэтому `Booking.confirm()` принимает PaymentCompleted и из PENDING: событие оплаты может прийти раньше, чем RoomReserved, потому что это разные топики.
- **PostgreSQL**: `bookings PARTITION BY RANGE (check_in)`. PK = `(id, check_in)`, так как ключ секционирования обязан входить в PK. Есть default-секция для дат вне диапазонов.
- Hash- или range-партиционирование: range удобнее по датам (архивировать старый год через `DETACH PARTITION`), hash даёт равномерную нагрузку.

### Transactions & consistency
- **Проблема dual write**: нельзя атомарно записать в БД и в Kafka. Решение — **transactional outbox**: событие пишется в таблицу `outbox_events` в той же транзакции, `OutboxRelay` отправляет его в Kafka. Доставка at-least-once.
- **Идемпотентность**: `processed_events(event_id PK)` пишется в той же транзакции, что и бизнес-изменение. Дубликат пропускается.
- **Сага (choreography)** вместо 2PC: 2PC блокирует ресурсы и не работает, если участник упал. Сага состоит из локальных транзакций и компенсаций (освобождение номера).
- **Двойное бронирование**: `FOR UPDATE SKIP LOCKED` блокирует строку номера, параллельная транзакция берёт следующий. Финальная гарантия — **EXCLUDE constraint** `no_double_booking`: БД физически не даст сохранить пересекающиеся даты для одного номера. При конфликте транзакция откатывается, Kafka error handler повторяет сообщение, и выбирается другой номер.
- **Двойная оплата**: `SELECT ... FOR UPDATE` (pessimistic lock), второй запрос увидит COMPLETED и получит 409.
- **Optimistic locking**: `@Version` в Booking. Параллельное обновление даёт исключение и retry.
- Уровень изоляции: READ COMMITTED (по умолчанию в Postgres). Хватает, потому что гонки закрыты блокировками и ограничениями. SERIALIZABLE дал бы то же, но с большим числом откатов.
- **Модели консистентности**: внутри одной БД strong (ACID). Между сервисами и между primary и replica — eventual. Для своей брони read-your-writes.

### Distributed systems fundamentals (сбои)
| Сбой | Что происходит |
|---|---|
| Kafka недоступна | бронь сохраняется, событие ждёт в outbox, отправится позже |
| Сервис упал посреди обработки | offset не закоммичен (ack-mode=record), сообщение прочитается снова, дубликат отсеет processed_events |
| Упал relay после отправки, до commit | событие уйдёт повторно, consumers идемпотентны |
| Упал 1 брокер | RF=3, ISR=2: работаем дальше, новые лидеры выбраны через KRaft |
| Упала реплика БД | чтение переключается на primary |
| Битое сообщение | сразу в `.DLT`, партиция не блокируется |
| Временная ошибка (БД, конфликт) | 3 повтора с паузой 1 с, потом DLT |
| Сетевые задержки | таймауты продюсера (`delivery.timeout.ms`), Hikari connectionTimeout |

- **CAP**: при разделении сети сервисы выбирают доступность (AP), данные догоняются позже (eventual consistency). Внутри одной Postgres — консистентность.

### Consensus
- Kafka в режиме **KRaft**: 3 контроллера образуют кворум **Raft**. Метаданные кластера (кто лидер партиции, ISR) хранятся в реплицированном логе. Нужно большинство (2 из 3), поэтому кластер переживает падение одного узла. ZooKeeper не нужен.
- Raft вкратце: лидер выбирается голосованием с term-номерами, лидер реплицирует лог, запись считается зафиксированной, когда её подтвердило большинство.

### Event-driven architecture
- Топики: `booking.events`, `room.events`, `payment.events`, плюс `*.DLT`.
- **Choreography** (у нас): каждый сервис реагирует на события, центрального дирижёра нет. **Orchestration**: отдельный оркестратор командует шагами. Минус хореографии в том, что поток сложнее увидеть целиком, поэтому есть диаграмма саги в README.
- Consumer groups: каждый сервис — своя группа, все получают все события. Внутри группы партиции делятся между потоками или экземплярами.

## 3. Где что лежит в коде
| Что спросят | Файл |
|---|---|
| Outbox | `*/messaging/OutboxService.java`, `OutboxRelay.java` |
| Идемпотентность | `*/messaging/IdempotencyGuard.java` |
| Retry/DLT | `*/messaging/KafkaErrorHandlingConfig.java` |
| Сага | `booking-service/.../BookingSaga.java`, `Booking.java` (переходы состояний) |
| Блокировка номера | `room-service/.../RoomRepository.java`, `ReservationService.java` |
| Блокировка платежа | `payment-service/.../PaymentRepository.java` |
| Реплика и чтение | `booking-service/.../ReadRouting.java`, `ClusterController.java` |
| Схемы БД, партиции, EXCLUDE | `db/booking/02-schema.sql`, `db/room/01-schema.sql` |
| Kafka-кластер, репликация Postgres | `docker-compose.yml`, `db/replica-entrypoint.sh` |

## 4. Если попросят что-то изменить на защите
- **Добавить партицию в Kafka**: в `TopicsConfig` поменять `partitions(3)` на `partitions(6)`. Количество партиций можно только увеличить, и порядок для старых ключей нарушится.
- **Добавить поле в событие**: добавить поле в record у продюсера. Старые consumers его проигнорируют.
- **Новая секция**: `CREATE TABLE bookings_2028 PARTITION OF bookings FOR VALUES FROM ('2028-01-01') TO ('2029-01-01');` Если в default уже лежат строки 2028 года, их сначала нужно перенести.
- **Новый тип номера**: `INSERT INTO room_types ...` и `rooms`, добавить в `BookingService.ROOM_TYPES`.
- **Сделать репликацию синхронной**: на primary `synchronous_standby_names='*'` и `synchronous_commit=on`. Тогда запись ждёт реплику: строже консистентность, но выше задержка, а при падении реплики запись встанет.
