Програма читає потік даних датчиків температури й вологості з Kafka, рахує середні значення
в sliding window за допомогою Spark Structured Streaming, порівнює їх з критеріями з файлу
[alerts_conditions.csv](alerts_conditions.csv) і записує алерти у вихідний Kafka-топік.

```
sensor_producer.py (×N) ──► building_sensors ──► alerts_streaming.py (Spark) ──► sensor_alerts ──► alerts_consumer.py
                                                         ▲
                                              alerts_conditions.csv
```

## Структура

| Файл | Призначення |
|---|---|
| [configs.py](configs.py) | Параметри підключення до Kafka (для `kafka-python` і для Spark), імена топіків |
| [create_topics.py](create_topics.py) | Створення вхідного й вихідного топіків |
| [sensor_producer.py](sensor_producer.py) | Крок 1: генерація даних одного датчика у `building_sensors` |
| [alerts_streaming.py](alerts_streaming.py) | Кроки 2–5: агрегація, cross join з критеріями, фільтрація, запис алертів у Kafka |
| [alerts_conditions.csv](alerts_conditions.csv) | Критерії алертів |
| [alerts_consumer.py](alerts_consumer.py) | Читання алертів з вихідного топіку (для перевірки) |
| [docker-compose.yml](docker-compose.yml) | Локальний брокер Kafka (KRaft) на `localhost:9092` |

Щоб імена топіків не дублювалися, до них додано префікс `mariia_timofieieva_`:
`mariia_timofieieva_building_sensors` (вхідний, той самий, що в попередньому ДЗ) і
`mariia_timofieieva_sensor_alerts` (вихідний).

## Запуск

Потрібні Python 3.10+, Java 17 або 21 (для Spark) і Docker.

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export JAVA_HOME=/opt/homebrew/opt/openjdk@17   # шлях до JDK 17/21
docker compose up -d                             # локальна Kafka 
python create_topics.py
```

Далі в окремих терміналах:

```bash
python alerts_streaming.py     # Spark-застосунок (кроки 2–5)
python alerts_consumer.py      # читання алертів з вихідного топіку
python sensor_producer.py      # датчик №1
python sensor_producer.py      # датчик №2 (одночасно з першим)
```

Під час першого запуску Spark завантажує конектор `spark-sql-kafka-0-10_2.13:4.0.1`.
За замовчуванням стрім читає лише нові повідомлення (`STARTING_OFFSETS=latest`);
щоб обробити топік з початку, запустіть `STARTING_OFFSETS=earliest python alerts_streaming.py`.
Для віддаленого брокера задайте `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_SECURITY_PROTOCOL`
(наприклад, `SASL_PLAINTEXT`), `KAFKA_SASL_MECHANISM`, `KAFKA_USERNAME`, `KAFKA_PASSWORD`.

## Опис виконання

### 1. Генерація потоку даних

Один запуск [sensor_producer.py](sensor_producer.py) відповідає одному датчику з випадковим ID (1000–9999),
постійним у межах запуску. Кожні 2 секунди (`-i` змінює інтервал) датчик надсилає в `building_sensors`
повідомлення з полями `id`, `temperature`, `humidity`, `timestamp`:

```json
{"id": 7479, "temperature": 45.83, "humidity": 28.7, "timestamp": "2026-11-26T09:47:49.964+00:00"}
```

Показники змінюються як випадкове блукання (температура 20–50°C, вологість 10–90%). Якщо генерувати
кожне значення незалежно, середнє за хвилину завжди було б близьким до середини діапазону й алерти
не спрацьовували б. При блуканні середні повільно дрейфують і час від часу виходять за допустимі межі.

На скриншоті два запуски програми працюють одночасно, з різними ID датчиків.

![Два датчики](screenshots/01_sensors.png)

### 2. Агрегація даних

[alerts_streaming.py](alerts_streaming.py) читає топік через `spark.readStream.format("kafka")`, розбирає JSON
(`from_json`) і перетворює `timestamp` на тип timestamp. Середні рахуються так:

```python
sensors.withWatermark("timestamp", "10 seconds")
       .groupBy(F.window("timestamp", "1 minute", "30 seconds"))
       .agg(F.avg("temperature").alias("t_avg"), F.avg("humidity").alias("h_avg"))
```

Стрім працює в режимі `append`, тому вікно потрапляє в обробку лише після закриття, коли watermark
пройшов його кінець. Тоді середні для вікна остаточні, і кожен алерт надсилається один раз.

### 3. Параметри алертів

Критерії зчитуються з [alerts_conditions.csv](alerts_conditions.csv) як статичний DataFrame,
тож змінити їх можна без зміни коду. Значення `-999` означає, що межа не використовується:

| code | умова | message |
|---|---|---|
| 101 | 0 ≤ h_avg ≤ 40 | It's too dry |
| 102 | 60 ≤ h_avg ≤ 100 | It's too wet |
| 103 | -300 ≤ t_avg ≤ 30 | It's too cold |
| 104 | 40 ≤ t_avg ≤ 300 | It's too hot |

### 4. Визначення алертів

Середні значення кожного вікна об'єднуються з усіма критеріями через `crossJoin`, а потім фільтруються:
рядок залишається, якщо середнє потрапляє в діапазон `[min, max]` (межа `-999` не перевіряється):

```python
averages.crossJoin(F.broadcast(conditions)).where(
    in_range(t_avg, temperature_min, temperature_max) & in_range(h_avg, humidity_min, humidity_max)
)
```

Одне вікно може дати кілька алертів, наприклад «too dry» і «too cold» одночасно.
У консолі для кожного мікробатчу виводяться середні значення закритих вікон і знайдені алерти.

![Середні значення та алерти](screenshots/02_averages_alerts.png)

### 5. Запис алертів у Kafka-топік

Алерти серіалізуються в JSON (`to_json(struct(...))`) і записуються в `mariia_timofieieva_sensor_alerts`
(ключ повідомлення — код алерту). Приклад повідомлення:

```json
{
  "window": {"start": "2026-11-26T09:48:00.000Z", "end": "2026-11-26T09:49:00.000Z"},
  "t_avg": 29.76,
  "h_avg": 36.52,
  "code": "101",
  "message": "It's too dry",
  "timestamp": "2026-11-26 09:49:30.018000"
}
```

На скриншоті [alerts_consumer.py](alerts_consumer.py) читає вихідний топік і показує, що
відфільтровані дані надійшли в Kafka.

![Алерти у вихідному топіку](screenshots/03_alerts_topic.png)
