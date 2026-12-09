## Этап 1. Генерация синтетических данных
 
### 1.1. Папка для данных

```
C:\Users\Александр\Documents\Проекты GitHub\contact_center-routing_analysis\1. Исходные данные (parquet)
```

Папка создается автоматически при первом запуске любого скрипта (`mkdir(exist_ok=True)`), либо вручную.

### 1.2. Структура скриптов

```
stage_1-synthetic_data/
├── agent_login.py              # Справочник сотрудников
├── generate_skills.py          # Справочник навыков
└── synthetic_call_generator.py # Факт-таблица сегментов звонков
```

Порядок запуска: agent_login.py -> generate_skills.py -> synthetic_call_generator.py. Первые два работают секунды, основной генератор - 3-5 минут.

### 1.3. Описание скриптов

| Скрипт | Назначение | Выход | Объем |
|---|---|---|---|
| agent_login.py | Генерация справочника сотрудников. 130 синтетических ФИО без повторов, фамилии склоняются по роду (Иванов -> Иванова). Сид 42, воспроизводимо | employees.parquet: employee_id ("0001"-"0130"), employee_name | 130 строк, 2 колонки |
| generate_skills.py | Справочник навыков (скиллов). 90 уникальных названий предметной области (Каско, Осаго, ДМС, Кредитная карта и т.д.), ID от 101 | skills.parquet: skill_id (101-190), skill_name | 90 строк, 2 колонки |
| synthetic_call_generator.py | Основная таблица фактов: сегменты звонков за 2026 год. Звонок = 1-8 сегментов, распределение 4/30/30/15/15/3/2/1, 30 типовых цепочек на каждую длину (10 шаблонов маршрутизации x 3 варианта навыка). Поля: 94 атрибута сегмента + 4 атрибута маршрутизации (segment_kind, chain_id, chain_types, chain_skill_set). Генерация помесячно, батчи 50K строк, сжатие snappy | 2026_01_01-2026_12_31_contact_center-routing_analysis.parquet | ~76K звонков/мес, ~250K сегментов/мес, итого ~3 млн строк, 98 колонок |

Зависимости всех трех: `pip install pandas pyarrow`.

### 1.4. Загрузка в DuckDB (DBeaver)

Файл БД DuckDB создается в папке проекта (например `contact_center-routing_analysis/DuckDB/routing.duckdb`), затем:

```sql
-- 1. Настройки для предотвращения ошибок с памятью
SET memory_limit = '6GB';
SET temp_directory = 'C:/Users/Александр/Documents/Проекты GitHub/contact_center-routing_analysis/DuckDB/temp';

-- 2. Факт-таблица сегментов звонков
CREATE OR REPLACE TABLE routing_analysis AS
SELECT *
FROM read_parquet('C:/Users/Александр/Documents/Проекты GitHub/contact_center-routing_analysis/1. Исходные данные (parquet)/2026_01_01-2026_12_31_contact_center-routing_analysis.parquet');

-- 3. Справочник сотрудников
CREATE OR REPLACE TABLE employees AS
SELECT * FROM 'C:/Users/Александр/Documents/Проекты GitHub/contact_center-routing_analysis/1. Исходные данные (parquet)/employees.parquet';

-- 4. Справочник навыков
CREATE OR REPLACE TABLE skills AS
SELECT * FROM 'C:/Users/Александр/Documents/Проекты GitHub/contact_center-routing_analysis/1. Исходные данные (parquet)/skills.parquet';

-- 5. Принудительное сохранение на диск
CHECKPOINT;
```

Результат: три таблицы в одной БД. Связи: routing_analysis.agent_login = employees.employee_id, routing_analysis.exit_skill/queue_skill_* = skills.skill_id. Это основа для дальнейшего анализа (SQL-запросы к DuckDB на этапе 2).

### Замечания по скриптам (не исправлял, скажи если править)

| № | Расхождение | Последствие | Решение |
|---|---|---|---|
| 1 | В генераторе 120 агентов (0001-0120), справочник на 130 (0001-0130) | 10 employee_id в employees не имеют звонков в routing_analysis. При JOIN LEFT часть справочника пустая | Синхронизировать: EMPLOYEE_COUNT=120 или n_agents=130 |
| 2 | Генератор использует скиллы 101-159 (59 шт.), справочник 101-190 (90 шт.) | 31 навык в skills без единого звонка | Передать в CallConfig тот же диапазон, что в справочнике |
| 3 | duration_sec = random(60, 900) не связан с суммой компонентов (queue+ring+talk+hold+consult+acw). При аномальном talk (до 12000 сек) duration < talk_sec | Логические противоречия в данных, проверочные запросы покажут отрицательное "прочее" время | duration_sec считать из компонентов + случайный setup |

Также учти: итоговый объем теперь ~3 млн строк (250K в месяц), а не 900K-1M, как в прежнем требовании. Если нужен миллион - меняй TARGET_SEGMENTS_PER_MONTH на 85_000.
