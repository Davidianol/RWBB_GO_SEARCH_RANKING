# Тестовое задание. Backend-разработчик (Go)

Сервис, который оптимизировано отдает Топ самых популярных поисковых запросов за последние 5 минут.


### Что надо

- Docker + Docker Compose
- Go 1.22+

### Запуск

```bash
git clone https://github.com/Davidianol/RWB_GO_SEARCH_RANKING
cd RWB_GO_SEARCH_RANKING
docker-compose up --build
```

Сервис поднимается на `http://localhost:8080`.
Топик `search.events` создался через `redpanda-init`.

### Тестовые запросы через Kafka

```bash
go run ./cmd/producer
```

Он отправит:
`
	"белые кроссовки",
	"iPhone 15",
	"белые кроссовки",
	"ноутбук игровой",
	"белые кроссовки",
	"iPhone 15",
	"платье летнее",
	"iPhone 15",
	"наушники беспроводные",
	"белые кроссовки",
}`

### End-to-end тесты (Postman&Newman)

```bash
npm install -g newman
newman run trends.postman_collection.json
```

---

## API

### `GET /top?limit=N`

Возвращает топ-N запросов за 5 минут. Default limit = 10, его поставить больше 100 не получится.

```bash
curl "http://localhost:8080/top?limit=5"
```

```json
{
  "items": [
    {"query":"белые кроссовки","count":3},
    {"query":"iPhone 15","count":2},
    {"query":"ноутбук игровой","count":1},
    {"query":"платье летнее","count":1},
    {"query":"наушники беспроводные","count":1}
  ]
}
```

### `GET /stop-words`

```bash
curl http://localhost:8080/stop-words
```

### `POST /stop-words`

Добавить слово в стоп-лист (динамически, сервер можно не перезагружать, но если хотите - можно)

```bash
curl -X POST http://localhost:8080/stop-words \
  -H "Content-Type: application/json" \
  -d '{"word": "купить"}'
```

### `DELETE /stop-words/{word}`

Тоже динамически.

```bash
curl -X DELETE http://localhost:8080/stop-words/купить
```

### `GET /health`

Проверка, что сервер жив, возвращает 200 OK.
```bash
curl http://localhost:8080/health   
```

### `GET /metrics`

Метрики в формате Prometheus.

```bash
curl http://localhost:8080/metrics
```

---

## Контракт Kafka payload

Формат события, которое смежный поисковый сервис публикует в топик `search.events`:

```json
{
  "request_id":  "01J8Z2K...",
  "user_id":     "12345",
  "device_id":   "device-abc",
  "ip":          "192.0.2.10",
  "query":       "Белые кроссовки",
  "occurred_at": "2026-05-26T20:00:00Z"
}
```

Зачем:
- `request_id` (string) -- дедубликация при повторной доставке Kafka
- `user_id` (string) -- дедбликация, если этот пользователь спамит запросами
- `device_id` (string) -- дедубликация как с `user_id`, если нет `user_id`
- `ip` (string) -- последняя попытка дедапа, когда нет ни `user_id`, ни `device_id` (дальше нет смысла копаться, ибо сервис станет перегруженным и могут возникнуть False Positive)
- `query` (string) -- сам поисковой запрос
- `occurred_at`	(RFC3339) -- нужны для защиты от устаревших событий.


**Выбор actor ID** (приоритет по убыванию):

```
actor = user_id    если есть
     иначе device_id   если user_id пуст
     иначе ip          если нет ни того, ни другого
```

---

## Архитектура

### Trace

1. Kafka topic: search.events
2. Kafka consumer (franz-go)
3. Запрос анализируем(Validate -> Normalize -> Anti-fraud)
4. Агрегируем в ring-buffer.
5. GET /top: atomic.Load(snapshot) -> JSON (на вывод)


### Ring buffer + globalCounts

Окно 5 минут реализовано через 300 секундных бакетов:
- **Пришло событие**: `bucket[now%300].counts[key]++`, `globalCounts[key]++`
- **Бакет устарел**: `globalCounts[key] -= bucket.counts[key]`, бакет очищается
- **Snapshot строится** из одной готовой `globalCounts`: O(unique keys)
- 
**Почему именно так:**


| Альтернатива                  | Причина отказа                                                |
|-------------------------------|---------------------------------------------------------------|
| Одна `map[string]int`         | Не умеет корректно удалять события старше 5 минут             |
| Пересчёт на каждый `GET /top` | O(300 × unique keys) на каждый запрос, очень много            |
| Список событий с timestamp    | Неограниченная память, дорогой scan                           |
| PostgreSQL                    | Нужна история, перегружен; здесь нужен live-виджет за 5 минут |

> Была идея вообще использовать отдельный "tired index"  с ежедневным сбросом и фильтрацией по дате, но это намного хуже скользящего окна, да там и других проблем полно, хоть и поиск будет точнее...
### Один aggregator

Весь mutable state принадлежит одной горутине, т. е. мьютексы не нужны в нем.  
HTTP handlers никогда не конкурируют за него: они делают только `atomic.Pointer.Load()`.

Если ооочень большая нагрузка, то можно сделать несколько агрегаторов по `hash(normalizedKey) % shards` + merge snapshot'ов. Но по бенчмарку показалось, что 1 агрегатор итак сойдет.

### Как происходит нормализация запросов

```
"Белые кроссовки"
```
1. toLower: "белые кроссовки"
2. tokenize: ["белые", "кроссовки"]
3. stem (ru/eng):["бел", "кроссовк"]
4. join: "бел кроссовк"


Стемминг через [Snowball](https://github.com/kljensen/snowball) (русский + английский). Использовал его вместо лемматизации, так как намного быстрее, при этом точность топа теряется не так сильно.
Пользователю возвращается **первый оригинальный вариант** запроса --  `"Белые кроссовки"`, не нормализованный ключ.

### Стоп-лист

Stop words проходят тот же нормализационный pipeline, как для query. Query исключается из топа, если хотя бы один токен пересекается со стоп-листом.

Обновление без перезапуска: `sync.RWMutex`. После изменения стоп-листа snapshot пересобирается на следующем тике меньше секунды.

### Anti-fraud

Три слоя защиты от накруток:

1. **Dedup по `request_id`** --  TTL 8 минут, защита от повторной доставки Kafka
2. **Dedup по actor + normalized query** -- TTL 1 минута, один actor засчитывается раз в минуту на один запрос.
3. Очистка устаревших записей каждые 2 минуты через background goroutine.

Это достаточно от простых накруток.

---

## Trade-offs

### Компромиссы ради производительности

| Компромисс                                              | Обоснование                                                                      |
|---------------------------------------------------------|----------------------------------------------------------------------------------|
| Данные in-memory, теряются при рестарте                 | По ТЗ сервис стартует пустым; live-тренды не требуют сохранности                 |
| Точность окна -- 1 секунда                              | Достаточно для виджета                                                           |
| Display -- первый оригинальный вариант, не самый частый | Просто и дёшево, можно улучшить на самый частый, но это не критично              |
| Один aggregator goroutine                               | Слабая точка при экстрамльном write load; решается sharding по normalized query  |
| Anti-fraud наш                                          | Полноценная система требует ML-сигналов, что сильно ударит по производительности |

### Проблемы в продуктовой постановке и их решения

- Последние 5 минут: интерпретировал как скользящее окно с точностью до секунды.
- Формат payload не задан:  ключевое решение -- включить `request_id` для идентификации запросов (вдруг дубль случайно) и три уровня actor identity для легкого антифрода.
- Нормализация не оговорена: был вопрос, как индентифицировать "одинаковые" запросы, вдруг, без нее "Айфон" и "айфон" могут быть разные. Реализацию писал выше. Стэмминг мог бы помочь семантически верно интерпретировать лучше, что лучше бы сказалось на качестве поиска, однако сильно проигрывало по производительности.
- "Аномальные всплески" - размытое требование: реализован rate limit 1 событие/минуту на пару actor+query. Просто и со вкусом, закрывает базовую потребность.

---

## Benchmarks

```bash
# все бенчмарки
go test -bench=. -benchmem -benchtime=5s ./intern/agregator/

# только read path
go test -bench=BenchmarkAggregator_Snapshot -benchmem -benchtime=10s ./intern/agregator/

# конкурентная нагрузка 50:1
go test -bench=BenchmarkAggregator_ConcurrentReadHeavy -benchmem -cpu=4 ./intern/agregator/
```

Мое окружение: Apple M1, Go 1.25, darwin/arm64

| Benchmark | ns/op | B/op | allocs/op | Что измеряет |
|---|---|---|---|---|
| Snapshot (read path) | 0.18 | 0 | 0 | `GET /top` — atomic load |
| Add (write path) | 94 | 0 | 0 | Запись события в ring buffer |
| RebuildSnapshot | 1395 | 1400 | 5 | Пересборка топа (1 раз/сек) |
| ConcurrentReadHeavy 50:1 | 0.23 | 0 | 0 | Конкурентная нагрузка read:write |

**Ключевые выводы:**

- `GET /top` выполняется за **0.18 ns** без аллокаций и блокировок -- `atomic.Pointer.Load()` является lock-free операцией.
- Конкурентная нагрузка 50:1 (соотношение из ТЗ) **не деградирует** read path: 0.23 ns против 0.18 ns в изоляции.
- Write path (94 ns) полностью изолирован от read path -- единственный aggregator goroutine владеет mutable state.
- `RebuildSnapshot` (1.4 μs, 5 allocs) вызывается **раз в секунду**, а не на каждый запрос -- стоимость амортизирована по всем reads.

---

## Мониторинг

```bash
curl http://localhost:8080/metrics
```

| Метрика | Тип | Что показывает |
|---|---|---|
| `trends_events_consumed_total` | Counter | Всего событий из Kafka |
| `trends_events_filtered_total{reason}` | Counter | Отброшенные антифродом |
| `trends_top_size` | Gauge | Уникальных запросов в топе прямо сейчас |
| `trends_top_request_duration_seconds` | Histogram | Латентность `GET /top` |
| `trends_stop_words_total` | Gauge | Размер стоп-листа |

---

## Зависимости

```bash
go get github.com/twmb/franz-go      # Kafka client
go get github.com/kljensen/snowball  # Stemming (ru + en)
go get github.com/prometheus/client_golang/prometheus  # Метрики
```