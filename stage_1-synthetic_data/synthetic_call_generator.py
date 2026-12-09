
# =============================================================================
# synthetic_call_generator.py
# Генератор синтетических данных контактного центра Avaya/CMS.
# Выход: один Parquet-файл, 94 исходных поля + 4 дополнительных.
# =============================================================================
import hashlib
import json
import random
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Dict, Iterator, List, Optional
from zoneinfo import ZoneInfo
import pyarrow as pa
import pyarrow.parquet as pq
# =============================================================================
# 1. НАСТРОЙКИ
# Основные параметры генерации. Для корректировки объема, периода и логики
# меняй значения именно здесь.
# =============================================================================
@dataclass
class GeneratorConfig:
    # Период генерации. Обе даты включаются.
    start_date: date = date(2026, 1, 1)
    end_date: date = date(2026, 12, 31)
    # Целевое количество сегментов в месяц.
    monthly_segments_target: int = 250_000
    # Допустимое случайное отклонение от целевого объема.
    monthly_target_variation: float = 0.04
    # Длительность каждого сегмента в секундах.
    min_segment_duration: int = 60
    max_segment_duration: int = 900
    # Временная зона локальных временных меток.
    timezone: str = "Europe/Moscow"
    # Часы начала звонков: 08:00-22:59:59.
    allowed_hours: List[int] = None
    # Веса распределения звонков по часам 08:00-22:00.
    hour_weights: List[int] = None
    # Распределение количества сегментов на звонок.
    segment_count_weights: Dict[int, int] = None
    # Количество цепочек каждой длины. Всего 30 цепочек.
    chain_counts_by_length: Dict[int, int] = None
    # Количество операторов на один навык.
    # Изменяй, если нужно увеличить или уменьшить пул операторов.
    agents_per_skill: int = 4
    # Количество синтетических транков.
    n_trunks: int = 200
    trunk_prefix: str = "T"
    # Вероятность, что caller_number будет содержать ID транка.
    trunk_caller_probability: float = 0.08
    # Вероятность заполнения синтетического CRM-поля.
    crm_payload_probability: float = 0.35
    # Seed для воспроизводимости.
    seed: int = 42
    # Размер батча записи в Parquet.
    batch_size: int = 25_000
    # Путь сохранения.
    output_dir: str = (
        r"C:\Users\Александр\Documents\Проекты GitHub"
        r"\contact-center-routing-analysis\1. Исходные данные (parquet)"
    )
    # Имя выходного файла.
    output_filename: str = (
        "2026_01_01-2026_12_31_contact-center-routing-analysis.parquet"
    )
    def __post_init__(self):
        if self.allowed_hours is None:
            self.allowed_hours = list(range(8, 23))
        if self.hour_weights is None:
            self.hour_weights = [2, 3, 5, 7, 8, 7, 6, 5, 4, 3, 2, 2, 2, 2, 1]
        if self.segment_count_weights is None:
            self.segment_count_weights = {
                1: 4, 2: 30, 3: 30, 4: 15,
                5: 15, 6: 3, 7: 2, 8: 1
            }
        if self.chain_counts_by_length is None:
            self.chain_counts_by_length = {
                1: 5, 2: 8, 3: 7, 4: 4,
                5: 3, 6: 1, 7: 1, 8: 1
            }
        if len(self.allowed_hours) != len(self.hour_weights):
            raise ValueError("Количество часов не совпадает с количеством весов.")
        if sum(self.segment_count_weights.values()) <= 0:
            raise ValueError("Сумма весов количества сегментов должна быть положительной.")
        if set(self.segment_count_weights) != set(range(1, 9)):
            raise ValueError("Распределение сегментов должно включать длины от 1 до 8.")
        if sum(self.chain_counts_by_length.values()) != 30:
            raise ValueError("В каталоге должно быть ровно 30 цепочек.")
        if set(self.chain_counts_by_length) != set(range(1, 9)):
            raise ValueError("Каталог должен включать цепочки длиной от 1 до 8.")
        if self.min_segment_duration <= 0:
            raise ValueError("Минимальная длительность должна быть больше нуля.")
        if self.max_segment_duration < self.min_segment_duration:
            raise ValueError("Максимальная длительность меньше минимальной.")
        if self.agents_per_skill < 1:
            raise ValueError("На каждый навык нужен хотя бы один оператор.")
        if not 0 <= self.monthly_target_variation < 1:
            raise ValueError("Отклонение месячного объема должно быть от 0 до 1.")
        if self.end_date < self.start_date:
            raise ValueError("Дата окончания периода раньше даты начала.")
# =============================================================================
# 2. СХЕМА ДАННЫХ
# Все 94 исходных поля сохранены. Добавлены только четыре новых поля.
#
# ВАЖНО:
# Строковые поля перечислены отдельно. Это устраняет ошибку ArrowInvalid,
# когда VDN, логин или номер вроде '6604' ошибочно трактуется как int16.
#
# Все числовые поля имеют тип int64. Это исключает переполнение int16/int32
# и упрощает запись синтетических счетчиков и идентификаторов.
# =============================================================================
BASE_COLUMNS = [
    "segment_id", "segment_uid", "acd_id", "call_date", "day_time_sec",
    "acw_sec", "hold_sec", "agent_login", "assist_flag", "audio_flag",
    "call_id", "caller_number", "conference_flag", "consult_sec",
    "direct_queue_flag", "dialed_number", "exit_vector", "outcome_code",
    "exit_priority", "exit_skill", "total_wait_sec", "exit_vdn",
    "duration_sec", "trunk_code",
    *[f"event_cnt_{i}" for i in range(1, 10)],
    "entry_vector", "entry_vdn",
    *[f"route_vdn_{i}" for i in range(2, 10)],
    "hold_flag", "hold_abandon_flag", "wrap_code", "dtmf_digits",
    "observer_login", "malicious_flag", "observe_flag",
    "origin_agent_login", "segment_no", "start_ts", "start_utc_ts",
    "end_ts", "end_utc_ts",
    "queue_skill_1", "queue_skill_2", "queue_skill_3",
    "talk_sec", "trunk_group", "transfer_flag", "agent_released",
    "answer_reason_code", "line_type_code", "exit_skill_level",
    "origin_reason_code", "net_in_sec", "origin_hold_sec",
    "global_call_uid", "agent_location_id", "trunk_location_id",
    "observer_location_id", "origin_location_id",
    *[f"wrap_code_{i}" for i in range(1, 6)],
    "queue_sec", "ring_sec", "uui_bytes", "crm_payload",
    "interrupt_type", "staffing_balance", "agent_skill_level",
    "pref_skill_match", "icr_resent_flag", "icr_pull_reason",
    "origin_attrib", "agent_attrib", "observer_attrib",
    "loaded_at", "event_at"
]
EXTRA_COLUMNS = [
    "segment_kind", "chain_id", "chain_types", "chain_skill_set"
]
OUTPUT_COLUMNS = BASE_COLUMNS + EXTRA_COLUMNS
if len(BASE_COLUMNS) != 94:
    raise RuntimeError(f"В исходной схеме {len(BASE_COLUMNS)} полей вместо 94.")
if len(OUTPUT_COLUMNS) != 98:
    raise RuntimeError(f"В итоговой схеме {len(OUTPUT_COLUMNS)} полей вместо 98.")
# Все текстовые поля, включая VDN, номера, логины и коды.
STRING_COLUMNS = {
    "agent_login",
    "call_id",
    "caller_number",
    "dialed_number",
    "exit_vdn",
    "trunk_code",
    "entry_vdn",
    "route_vdn_2",
    "route_vdn_3",
    "route_vdn_4",
    "route_vdn_5",
    "route_vdn_6",
    "route_vdn_7",
    "route_vdn_8",
    "route_vdn_9",
    "wrap_code",
    "dtmf_digits",
    "observer_login",
    "origin_agent_login",
    "line_type_code",
    "global_call_uid",
    "crm_payload",
    "segment_kind",
    "chain_id",
    "chain_types",
    "chain_skill_set",
    "wrap_code_1",
    "wrap_code_2",
    "wrap_code_3",
    "wrap_code_4",
    "wrap_code_5"
}
TIMESTAMP_COLUMNS = {
    "call_date",
    "loaded_at",
    "event_at"
}
# Проверяем, что каждое поле имеет ровно одну категорию типа.
if STRING_COLUMNS & TIMESTAMP_COLUMNS:
    raise RuntimeError("Поле одновременно объявлено строковым и временным.")
if (STRING_COLUMNS | TIMESTAMP_COLUMNS) - set(OUTPUT_COLUMNS):
    raise RuntimeError("В типах указаны поля, отсутствующие в схеме.")
NUMERIC_COLUMNS = set(OUTPUT_COLUMNS) - STRING_COLUMNS - TIMESTAMP_COLUMNS
if len(STRING_COLUMNS) + len(TIMESTAMP_COLUMNS) + len(NUMERIC_COLUMNS) != len(OUTPUT_COLUMNS):
    raise RuntimeError("Не все поля распределены по типам.")
def make_arrow_schema() -> pa.Schema:
    fields = []
    for column in OUTPUT_COLUMNS:
        if column in STRING_COLUMNS:
            dtype = pa.string()
        elif column in TIMESTAMP_COLUMNS:
            dtype = pa.timestamp("ms")
        else:
            dtype = pa.int64()
        fields.append(pa.field(column, dtype, nullable=True))
    return pa.schema(fields)
PARQUET_SCHEMA = make_arrow_schema()
# =============================================================================
# 3. СИНТЕТИЧЕСКИЕ СПРАВОЧНИКИ
# VDN, транки и навыки генерируются искусственно.
# Реальные номера и реальные логины не используются.
# =============================================================================
def make_unique_numbers(start: int, end: int, count: int) -> List[str]:
    if count > end - start + 1:
        raise ValueError("Недостаточно значений для уникального набора.")
    return [str(value) for value in random.sample(range(start, end + 1), count)]
class VDNPool:
    def __init__(self):
        self.agent_vdns = (
            make_unique_numbers(3000, 3999, 12)
            + make_unique_numbers(6000, 6999, 12)
        )
        self.short_vdns = make_unique_numbers(5000, 5999, 8)
        self.service_vdns = make_unique_numbers(77000000, 77999999, 4)
        self.robot_vdns = make_unique_numbers(88000000, 88999999, 6)
        self.feedback_vdn = "77000001"
        while self.feedback_vdn in self.service_vdns:
            self.feedback_vdn = str(random.randint(77000000, 77999999))
        self.entry_vdns = self.agent_vdns + self.short_vdns + self.service_vdns
    def for_kind(self, kind: str) -> str:
        if kind == "entry":
            return random.choice(self.entry_vdns)
        if kind == "queue":
            return random.choice(self.agent_vdns)
        if kind == "robot":
            return random.choice(self.robot_vdns)
        if kind in {"agent", "consult"}:
            return random.choice(self.agent_vdns)
        if kind == "feedback":
            return self.feedback_vdn
        raise ValueError(f"Неизвестный тип сегмента: {kind}")
class TrunkPool:
    def __init__(self, count: int, prefix: str):
        self.ids = [f"{prefix}{i:05d}" for i in range(1, count + 1)]
    def random(self) -> str:
        return random.choice(self.ids)
class AgentPool:
    def __init__(self, skills: List[int], agents_per_skill: int):
        # Один оператор имеет ровно один навык.
        # Логины формируются с ведущими нулями: 0001, 0002 и т.д.
        self.skill_by_login: Dict[str, int] = {}
        self.location_by_login: Dict[str, int] = {}
        self.agents_by_skill: Dict[int, List[str]] = defaultdict(list)
        login_number = 1
        for skill in skills:
            for _ in range(agents_per_skill):
                login = f"{login_number:04d}"
                self.skill_by_login[login] = skill
                self.location_by_login[login] = random.randint(1, 5)
                self.agents_by_skill[skill].append(login)
                login_number += 1
    def random_by_skill(self, skill: int) -> str:
        operators = self.agents_by_skill.get(skill)
        if not operators:
            raise ValueError(f"Нет операторов с навыком {skill}.")
        return random.choice(operators)
    def location_of(self, login: Optional[str]) -> Optional[int]:
        return self.location_by_login.get(login) if login else None
# =============================================================================
# 4. КАТАЛОГ ЦЕПОЧЕК
# Всего 30 уникальных цепочек.
# Распределение: 5 / 8 / 7 / 4 / 3 / 1 / 1 / 1.
# У каждой цепочки уникальный ID и отдельный навык.
# В каждой цепочке есть хотя бы один рабочий сегмент agent/consult.
# =============================================================================
SEGMENT_KINDS = ["entry", "queue", "robot", "agent", "consult", "feedback"]
WORKING_KINDS = {"agent", "consult"}
@dataclass(frozen=True)
class Chain:
    chain_id: str
    length: int
    kinds: tuple
    skill: int
    @property
    def chain_types(self) -> str:
        return " > ".join(self.kinds)
    @property
    def chain_skill_set(self) -> str:
        return json.dumps([self.skill])
def build_chain_catalog(cfg: GeneratorConfig) -> Dict[int, List[Chain]]:
    catalog: Dict[int, List[Chain]] = defaultdict(list)
    chain_number = 0
    next_skill = 1001
    for length, count in cfg.chain_counts_by_length.items():
        for _ in range(count):
            chain_number += 1
            kinds = [random.choice(SEGMENT_KINDS) for _ in range(length)]
            # Гарантируем хотя бы один рабочий сегмент в каждой цепочке.
            if not any(kind in WORKING_KINDS for kind in kinds):
                kinds[random.randrange(length)] = random.choice(list(WORKING_KINDS))
            catalog[length].append(
                Chain(
                    chain_id=f"CH{chain_number:03d}",
                    length=length,
                    kinds=tuple(kinds),
                    skill=next_skill
                )
            )
            next_skill += 1
    all_chains = [chain for chains in catalog.values() for chain in chains]
    if len(all_chains) != 30:
        raise RuntimeError("Количество цепочек отличается от 30.")
    if len({chain.chain_id for chain in all_chains}) != 30:
        raise RuntimeError("Обнаружены повторяющиеся chain_id.")
    if len({chain.skill for chain in all_chains}) != 30:
        raise RuntimeError("Навыки цепочек должны быть уникальными.")
    return dict(catalog)
# =============================================================================
# 5. ВРЕМЕННАЯ ЛОГИКА
# Каждый сегмент начинается ровно после окончания предыдущего.
# Длительность каждого сегмента выбирается независимо от 60 до 900 секунд.
# Весь звонок должен завершиться в пределах даты начала.
# Локальное время переводится в UTC через Europe/Moscow.
# =============================================================================
def local_epoch(dt: datetime, timezone: ZoneInfo) -> int:
    return int(dt.replace(tzinfo=timezone).timestamp())
def utc_epoch(dt: datetime, timezone: ZoneInfo) -> int:
    return int(
        dt.replace(tzinfo=timezone)
        .astimezone(ZoneInfo("UTC"))
        .timestamp()
    )
def choose_call_start(
    call_date: date,
    total_duration: int,
    cfg: GeneratorConfig
) -> datetime:
    # Максимальная секунда начала с учетом общей длительности звонка.
    max_start_second = 86_399 - total_duration
    eligible = [
        (hour, weight)
        for hour, weight in zip(cfg.allowed_hours, cfg.hour_weights)
        if hour * 3600 <= max_start_second
    ]
    if not eligible:
        raise ValueError("Цепочка не помещается в календарный день.")
    hours = [item[0] for item in eligible]
    weights = [item[1] for item in eligible]
    hour = random.choices(hours, weights=weights, k=1)[0]
    max_second_in_hour = min(3599, max_start_second - hour * 3600)
    second_in_hour = random.randint(0, max_second_in_hour)
    return datetime.combine(call_date, time()) + timedelta(
        hours=hour, seconds=second_in_hour
    )
# =============================================================================
# 6. ПОСТРОЕНИЕ ОДНОГО ЗВОНКА
# Все поля заполняются на уровне сегмента.
# talk/queue/hold/ring/acw генерируются независимо от duration_sec.
# Это намеренное упрощение, согласованное для данной модели.
# =============================================================================
class CallBuilder:
    def __init__(
        self,
        cfg: GeneratorConfig,
        vdns: VDNPool,
        trunks: TrunkPool,
        agents: AgentPool
    ):
        self.cfg = cfg
        self.vdns = vdns
        self.trunks = trunks
        self.agents = agents
        self.timezone = ZoneInfo(cfg.timezone)
    def build(
        self,
        call_number: int,
        chain: Chain,
        call_date: date,
        segment_id_start: int,
        segment_uid_start: int
    ) -> List[dict]:
        # Независимая случайная длительность каждого сегмента.
        durations = [
            random.randint(
                self.cfg.min_segment_duration,
                self.cfg.max_segment_duration
            )
            for _ in range(chain.length)
        ]
        total_duration = sum(durations)
        start_dt = choose_call_start(call_date, total_duration, self.cfg)
        # Клиентский номер: 9 + 9 случайных цифр.
        caller_phone = "9" + "".join(random.choices("0123456789", k=9))
        # В части строк вместо телефонного номера может быть ID транка.
        caller_number = (
            self.trunks.random()
            if random.random() < self.cfg.trunk_caller_probability
            else caller_phone
        )
        call_id = str(call_number)
        # Уникальный идентификатор звонка в строковом формате.
        global_call_uid = hashlib.md5(
            f"{call_id}_{start_dt.isoformat()}".encode("utf-8")
        ).hexdigest()[:20].upper()
        route_vdns = [self.vdns.for_kind(kind) for kind in chain.kinds]
        entry_vdn = route_vdns[0]
        entry_vector = random.randint(100, 999)
        chain_types = chain.chain_types
        chain_skill_set = chain.chain_skill_set
        rows = []
        current_dt = start_dt
        previous_agent = None
        for index, kind in enumerate(chain.kinds):
            segment_no = index + 1
            is_first = index == 0
            is_last = index == chain.length - 1
            duration = durations[index]
            segment_end = current_dt + timedelta(seconds=duration)
            # Оператор и навык назначаются только рабочим типам сегментов.
            if kind in WORKING_KINDS:
                agent_login = self.agents.random_by_skill(chain.skill)
                agent_skill = chain.skill
                agent_location = self.agents.location_of(agent_login)
            else:
                agent_login = None
                agent_skill = None
                agent_location = None
            # Компоненты длительности генерируются независимо.
            if kind in WORKING_KINDS:
                talk_sec = random.randint(20, 600)
                queue_sec = random.randint(0, 120)
                ring_sec = random.randint(1, 20)
                acw_sec = random.randint(5, 45)
                hold_sec = random.choices(
                    [0, random.randint(5, 120)],
                    weights=[88, 12],
                    k=1
                )[0]
                consult_sec = (
                    random.randint(10, 180)
                    if kind == "consult" and random.random() < 0.08
                    else 0
                )
            elif kind == "queue":
                talk_sec = 0
                queue_sec = random.randint(1, 300)
                ring_sec = 0
                acw_sec = 0
                hold_sec = 0
                consult_sec = 0
            elif kind == "entry":
                talk_sec = 0
                queue_sec = random.choices(
                    [0, random.randint(1, 120)],
                    weights=[40, 60],
                    k=1
                )[0]
                ring_sec = 0
                acw_sec = 0
                hold_sec = 0
                consult_sec = 0
            elif kind == "robot":
                talk_sec = 0
                queue_sec = random.randint(0, 30)
                ring_sec = 0
                acw_sec = 0
                hold_sec = 0
                consult_sec = 0
            elif kind == "feedback":
                talk_sec = 0
                queue_sec = 0
                ring_sec = 0
                acw_sec = 0
                hold_sec = 0
                consult_sec = 0
            else:
                raise ValueError(f"Неизвестный тип сегмента: {kind}")
            hold_abandon_flag = (
                1 if hold_sec > 0 and random.random() < 0.01 else 0
            )
            if hold_abandon_flag:
                talk_sec = 0
            if is_last:
                if kind in WORKING_KINDS:
                    outcome_code = 2 if not hold_abandon_flag else 3
                elif kind == "feedback":
                    outcome_code = random.choices(
                        [1, 3, 4, 6],
                        weights=[10, 5, 5, 80],
                        k=1
                    )[0]
                elif kind in {"entry", "queue"}:
                    outcome_code = random.choices(
                        [3, 5, 7],
                        weights=[50, 15, 35],
                        k=1
                    )[0]
                else:
                    outcome_code = random.choice([6, 7])
            else:
                outcome_code = 4
            transfer_flag = 0 if is_last else 1
            dialed_number = route_vdns[index]
            # В calling_pty могут встречаться номер клиента, транк или
            # внутренний логин предыдущего оператора.
            calling_number = caller_number
            if previous_agent and kind in {"agent", "consult", "queue"}:
                if random.random() < 0.50:
                    calling_number = previous_agent
            if kind == "robot" and random.random() < 0.30:
                calling_number = self.trunks.random()
            if kind == "entry" and random.random() < 0.08:
                calling_number = self.trunks.random()
            queue_skill = chain.skill if kind in WORKING_KINDS else None
            # Создаем строку с полным набором полей.
            row = {column: None for column in OUTPUT_COLUMNS}
            row.update({
                "segment_id": segment_id_start + index,
                "segment_uid": segment_uid_start + index,
                "acd_id": 1,
                "call_date": datetime.combine(call_date, time()),
                "day_time_sec": (
                    current_dt.hour * 3600
                    + current_dt.minute * 60
                    + current_dt.second
                ),
                "acw_sec": acw_sec,
                "hold_sec": hold_sec,
                "agent_login": agent_login,
                "assist_flag": random.choices([0, 1], weights=[98, 2], k=1)[0] if agent_login else 0,
                "audio_flag": 0,
                "call_id": call_id,
                "caller_number": calling_number,
                "conference_flag": random.choices([0, 1], weights=[95, 5], k=1)[0] if agent_login else 0,
                "consult_sec": consult_sec,
                "direct_queue_flag": 1 if kind == "queue" else 0,
                "dialed_number": dialed_number,
                "exit_vector": random.randint(100, 999),
                "outcome_code": outcome_code,
                "exit_priority": random.randint(1, 6),
                "exit_skill": agent_skill,
                "total_wait_sec": queue_sec + ring_sec,
                "exit_vdn": dialed_number if is_last else None,
                "duration_sec": duration,
                "trunk_code": self.trunks.random(),
                "entry_vector": entry_vector,
                "entry_vdn": entry_vdn,
                "hold_flag": 1 if hold_sec > 0 else 0,
                "hold_abandon_flag": hold_abandon_flag,
                "wrap_code": str(random.randint(1, 9)).zfill(4) if agent_login else None,
                "dtmf_digits": (
                    "".join(random.choices("123456", k=random.randint(1, 6)))
                    if kind == "robot" else None
                ),
                "observer_login": None,
                "malicious_flag": 0,
                "observe_flag": 0,
                "origin_agent_login": previous_agent,
                "segment_no": segment_no,
                "start_ts": local_epoch(current_dt, self.timezone),
                "start_utc_ts": utc_epoch(current_dt, self.timezone),
                "end_ts": local_epoch(segment_end, self.timezone),
                "end_utc_ts": utc_epoch(segment_end, self.timezone),
                "queue_skill_1": queue_skill,
                "queue_skill_2": None,
                "queue_skill_3": None,
                "talk_sec": talk_sec,
                "trunk_group": random.randint(1, 20),
                "transfer_flag": transfer_flag,
                "agent_released": random.choice([0, 1]) if agent_login else 0,
                "answer_reason_code": random.randint(1, 10) if agent_login else 0,
                "line_type_code": "T" if calling_number.startswith("T") else "P",
                "exit_skill_level": random.randint(1, 16) if agent_login else 0,
                "origin_reason_code": random.randint(0, 10),
                "net_in_sec": random.randint(0, 30),
                "origin_hold_sec": random.randint(0, 60),
                "global_call_uid": global_call_uid,
                "agent_location_id": agent_location,
                "trunk_location_id": random.randint(1, 5),
                "observer_location_id": None,
                "origin_location_id": (
                    self.agents.location_of(previous_agent)
                    if previous_agent else None
                ),
                "queue_sec": queue_sec,
                "ring_sec": ring_sec,
                "uui_bytes": 0,
                "crm_payload": None,
                "interrupt_type": 0,
                "staffing_balance": random.randint(0, 2),
                "agent_skill_level": random.randint(1, 16) if agent_login else 0,
                "pref_skill_match": random.randint(1, 3) if agent_login else 0,
                "icr_resent_flag": 0,
                "icr_pull_reason": 0,
                "origin_attrib": random.randint(0, 1000),
                "agent_attrib": random.randint(0, 1000) if agent_login else None,
                "observer_attrib": None,
                "loaded_at": segment_end + timedelta(minutes=random.randint(1, 30)),
                "event_at": current_dt,
                "segment_kind": kind,
                "chain_id": chain.chain_id,
                "chain_types": chain_types,
                "chain_skill_set": chain_skill_set
            })
            # Счетчик события по номеру сегмента.
            row[f"event_cnt_{segment_no}"] = 1
            # Остальные VDN маршрута записываются в route_vdn_2...route_vdn_9.
            for route_position in range(2, 10):
                if route_position - 1 < len(route_vdns):
                    row[f"route_vdn_{route_position}"] = route_vdns[route_position - 1]
            # Синтетическая CRM-структура.
            if random.random() < self.cfg.crm_payload_probability:
                payload = json.dumps({
                    "synthetic": True,
                    "call": call_id,
                    "segment": segment_no
                })
                row["crm_payload"] = payload
                row["uui_bytes"] = len(payload.encode("utf-8"))
            # Поля wrap_code_1...wrap_code_5 заполняются на рабочих сегментах.
            if agent_login:
                row["wrap_code_1"] = row["wrap_code"]
                previous_agent = agent_login
            rows.append(row)
            # Следующий сегмент начинается ровно в момент окончания текущего.
            current_dt = segment_end
        # Контроль, что звонок не вышел за пределы даты начала.
        if current_dt.date() != call_date:
            raise RuntimeError("Звонок вышел за пределы календарного дня.")
        # Контроль последовательности временных интервалов.
        for previous, current in zip(rows, rows[1:]):
            if previous["end_ts"] != current["start_ts"]:
                raise RuntimeError("Обнаружен разрыв или перекрытие сегментов.")
        return rows
# =============================================================================
# 7. ВЫБОР ЦЕПОЧКИ И ГЕНЕРАЦИЯ ПО МЕСЯЦАМ
# Длина цепочки выбирается по заданным весам.
# Затем случайно выбирается одна цепочка соответствующей длины.
# Месячная цель случайно отклоняется в пределах заданного процента.
# =============================================================================
def random_month_target(cfg: GeneratorConfig) -> int:
    low = int(cfg.monthly_segments_target * (1 - cfg.monthly_target_variation))
    high = int(cfg.monthly_segments_target * (1 + cfg.monthly_target_variation))
    return random.randint(low, high)
def choose_chain(
    cfg: GeneratorConfig,
    catalog: Dict[int, List[Chain]]
) -> Chain:
    lengths = list(cfg.segment_count_weights.keys())
    weights = list(cfg.segment_count_weights.values())
    length = random.choices(lengths, weights=weights, k=1)[0]
    return random.choice(catalog[length])
def month_starts(start_date: date, end_date: date) -> Iterator[date]:
    current = date(start_date.year, start_date.month, 1)
    while current <= end_date:
        yield current
        if current.month == 12:
            current = date(current.year + 1, 1, 1)
        else:
            current = date(current.year, current.month + 1, 1)
def month_end(month_start: date, end_date: date) -> date:
    if month_start.month == 12:
        next_month = date(month_start.year + 1, 1, 1)
    else:
        next_month = date(month_start.year, month_start.month + 1, 1)
    return min(next_month - timedelta(days=1), end_date)
# =============================================================================
# 8. ПРОВЕРКА ТИПОВ ПЕРЕД ЗАПИСЬЮ
# Проверяем значения каждой строки до передачи в PyArrow.
# Если в колонке окажется строка вместо числа, ошибка будет содержать имя поля.
# =============================================================================
def validate_batch_types(rows: List[dict]) -> None:
    for row_number, row in enumerate(rows):
        for column in STRING_COLUMNS:
            value = row[column]
            if value is not None and not isinstance(value, str):
                raise TypeError(
                    f"Строка батча {row_number}, колонка {column}: "
                    f"ожидалась строка, получено {type(value).__name__}: {value!r}"
                )
        for column in TIMESTAMP_COLUMNS:
            value = row[column]
            if value is not None and not isinstance(value, datetime):
                raise TypeError(
                    f"Строка батча {row_number}, колонка {column}: "
                    f"ожидался datetime, получено {type(value).__name__}: {value!r}"
                )
        for column in NUMERIC_COLUMNS:
            value = row[column]
            if value is not None and (
                isinstance(value, bool) or not isinstance(value, int)
            ):
                raise TypeError(
                    f"Строка батча {row_number}, колонка {column}: "
                    f"ожидалось целое число, получено {type(value).__name__}: {value!r}"
                )
# =============================================================================
# 9. ОСНОВНОЙ ГЕНЕРАТОР
# Генерация идет батчами, без накопления всего датасета в оперативной памяти.
# segment_id и segment_uid назначаются последовательно и без повторов.
# =============================================================================
class CallDataGenerator:
    def __init__(self, cfg: GeneratorConfig):
        self.cfg = cfg
        random.seed(cfg.seed)
        self.vdns = VDNPool()
        self.trunks = TrunkPool(cfg.n_trunks, cfg.trunk_prefix)
        self.catalog = build_chain_catalog(cfg)
        # Операторы создаются под все навыки каталога.
        all_skills = sorted({
            chain.skill
            for chains in self.catalog.values()
            for chain in chains
        })
        self.agents = AgentPool(all_skills, cfg.agents_per_skill)
        self.builder = CallBuilder(cfg, self.vdns, self.trunks, self.agents)
        self.next_segment_id = 1
        self.next_segment_uid = 1_000_000_000_000
        self.next_call_id = 1
    def generate_month(self, month_start: date) -> Iterator[List[dict]]:
        period_end = month_end(month_start, self.cfg.end_date)
        target = random_month_target(self.cfg)
        generated = 0
        calls = 0
        while generated < target:
            chain = choose_chain(self.cfg, self.catalog)
            call_date = month_start + timedelta(
                days=random.randint(0, (period_end - month_start).days)
            )
            rows = self.builder.build(
                call_number=self.next_call_id,
                chain=chain,
                call_date=call_date,
                segment_id_start=self.next_segment_id,
                segment_uid_start=self.next_segment_uid
            )
            self.next_call_id += 1
            self.next_segment_id += len(rows)
            self.next_segment_uid += len(rows)
            generated += len(rows)
            calls += 1
            yield rows
        print(
            f"{month_start:%Y-%m}: "
            f"звонков {calls:,}; сегментов {generated:,}; "
            f"цель {target:,}"
        )
    def run(self) -> Path:
        output_dir = Path(self.cfg.output_dir)
        output_dir.mkdir(parents=True, exist_ok=True)
        output_path = output_dir / self.cfg.output_filename
        writer = None
        batch: List[dict] = []
        total_rows = 0
        try:
            writer = pq.ParquetWriter(
                str(output_path),
                PARQUET_SCHEMA,
                compression="snappy",
                use_dictionary=True
            )
            for month_start in month_starts(
                self.cfg.start_date,
                self.cfg.end_date
            ):
                for call_rows in self.generate_month(month_start):
                    batch.extend(call_rows)
                    if len(batch) >= self.cfg.batch_size:
                        validate_batch_types(batch)
                        table = pa.Table.from_pylist(
                            batch,
                            schema=PARQUET_SCHEMA
                        )
                        writer.write_table(table)
                        total_rows += len(batch)
                        batch.clear()
            if batch:
                validate_batch_types(batch)
                table = pa.Table.from_pylist(
                    batch,
                    schema=PARQUET_SCHEMA
                )
                writer.write_table(table)
                total_rows += len(batch)
                batch.clear()
        finally:
            if writer is not None:
                writer.close()
        # Проверяем итоговый Parquet после закрытия файла.
        parquet_file = pq.ParquetFile(str(output_path))
        actual_columns = parquet_file.schema_arrow.names
        if actual_columns != OUTPUT_COLUMNS:
            raise RuntimeError("Состав или порядок колонок Parquet не совпадает со схемой.")
        if parquet_file.metadata.num_rows != total_rows:
            raise RuntimeError("Число строк в Parquet не совпадает с числом записанных строк.")
        if len(actual_columns) != 98:
            raise RuntimeError(f"В Parquet записано {len(actual_columns)} колонок вместо 98.")
        print("\nГенерация завершена.")
        print(f"Файл: {output_path}")
        print(f"Строк: {total_rows:,}")
        print(f"Колонок: {len(actual_columns)}")
        print(f"Размер: {output_path.stat().st_size / (1024 ** 2):.2f} MB")
        print(f"Звонков: {self.next_call_id - 1:,}")
        print(f"Операторов: {len(self.agents.skill_by_login):,}")
        print(f"Навыков: {len(self.agents.agents_by_skill):,}")
        print(f"Цепочек: {sum(len(items) for items in self.catalog.values())}")
        print("\nТипы полей:")
        print(f"  Строковые: {len(STRING_COLUMNS)}")
        print(f"  Временные: {len(TIMESTAMP_COLUMNS)}")
        print(f"  Числовые: {len(NUMERIC_COLUMNS)}")
        return output_path
# =============================================================================
# 10. ЗАПУСК
# Для тестового запуска временно измени monthly_segments_target на 5_000,
# а monthly_target_variation на 0. После проверки верни исходные настройки.
# =============================================================================
if __name__ == "__main__":
    config = GeneratorConfig()
    generator = CallDataGenerator(config)
    generator.run()
