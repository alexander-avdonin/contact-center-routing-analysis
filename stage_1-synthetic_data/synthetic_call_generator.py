# =============================================================================
# synthetic_call_generator.py
# Генератор синтетических данных контактного центра.
# Сохраняет исходные поля CMS/Avaya и дополнительные атрибуты маршрутизации.
# Выходной формат: только Parquet.
# =============================================================================
import os
import json
import random
import hashlib
import calendar
from pathlib import Path
from datetime import datetime, timedelta
from dataclasses import dataclass, field
from typing import List, Optional, Dict, Tuple
import pandas as pd
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

random.seed(42)
np.random.seed(42)

# =============================================================================
# 1. КОНСТАНТЫ
# =============================================================================
SEG_WEIGHTS = {1: 0.04, 2: 0.30, 3: 0.30, 4: 0.15, 5: 0.15, 6: 0.03, 7: 0.02, 8: 0.01}
KINDS = ("entry", "queue", "robot", "agent", "consult", "feedback")
SKILLS = list(range(101, 160))
HOURS = list(range(8, 23))
HOUR_WEIGHTS = [2, 3, 5, 7, 8, 7, 6, 5, 4, 3, 2, 2, 2, 2, 1]
TARGET_SEGMENTS_PER_MONTH = 250_000
AVERAGE_SEGMENTS_PER_CALL = sum(k * v for k, v in SEG_WEIGHTS.items())
CALLS_PER_MONTH = round(TARGET_SEGMENTS_PER_MONTH / AVERAGE_SEGMENTS_PER_CALL)
BATCH_SIZE = 50_000

# =============================================================================
# 2. БАЗОВЫЕ ШАБЛОНЫ ЦЕПОЧЕК
# 10 базовых сценариев на каждую длину из исходной модели.
# Для получения 30 сценариев каждый шаблон комбинируется с разными навыками.
# =============================================================================
BASE_CHAINS = {
    1: [
        (16, ("entry",)), (14, ("queue",)), (12, ("agent",)), (10, ("robot",)),
        (10, ("robot",)), (10, ("feedback",)), (8, ("queue",)), (8, ("agent",)),
        (6, ("agent",)), (6, ("entry",))
    ],
    2: [
        (28, ("entry", "agent")), (22, ("entry", "feedback")), (10, ("entry", "queue")),
        (10, ("agent", "feedback")), (8, ("robot", "agent")), (6, ("entry", "consult")),
        (5, ("agent", "agent")), (4, ("robot", "agent")), (4, ("entry", "robot")),
        (3, ("robot", "feedback"))
    ],
    3: [
        (30, ("entry", "agent", "feedback")), (25, ("entry", "agent", "agent")),
        (10, ("entry", "robot", "agent")), (8, ("robot", "agent", "feedback")),
        (6, ("entry", "agent", "consult")), (6, ("entry", "agent", "queue")),
        (5, ("agent", "agent", "feedback")), (4, ("entry", "robot", "feedback")),
        (4, ("robot", "agent", "agent")), (2, ("entry", "agent", "robot"))
    ],
    4: [
        (25, ("entry", "agent", "agent", "feedback")),
        (20, ("entry", "agent", "agent", "agent")),
        (10, ("entry", "robot", "agent", "feedback")),
        (8, ("entry", "agent", "consult", "agent")),
        (8, ("agent", "agent", "agent", "feedback")),
        (7, ("agent", "agent", "agent", "agent")),
        (6, ("entry", "agent", "agent", "queue")),
        (6, ("robot", "agent", "agent", "feedback")),
        (5, ("entry", "robot", "agent", "feedback")),
        (5, ("entry", "agent", "robot", "feedback"))
    ],
    5: [
        (25, ("entry", "agent", "agent", "agent", "feedback")),
        (18, ("entry", "agent", "agent", "agent", "agent")),
        (12, ("entry", "robot", "agent", "agent", "feedback")),
        (10, ("entry", "agent", "consult", "agent", "feedback")),
        (10, ("agent", "agent", "agent", "agent", "feedback")),
        (8, ("entry", "agent", "agent", "consult", "agent")),
        (7, ("entry", "robot", "agent", "agent", "agent")),
        (5, ("entry", "agent", "robot", "agent", "feedback")),
        (3, ("robot", "agent", "agent", "agent", "feedback")),
        (2, ("entry", "agent", "agent", "agent", "queue"))
    ],
    6: [
        (25, ("entry", "agent", "agent", "agent", "agent", "feedback")),
        (15, ("entry", "agent", "agent", "agent", "agent", "agent")),
        (15, ("entry", "robot", "agent", "agent", "agent", "feedback")),
        (12, ("entry", "agent", "consult", "agent", "agent", "feedback")),
        (10, ("agent", "agent", "agent", "agent", "agent", "feedback")),
        (8, ("entry", "agent", "agent", "agent", "consult", "agent")),
        (6, ("entry", "robot", "agent", "agent", "agent", "agent")),
        (5, ("entry", "agent", "agent", "robot", "agent", "feedback")),
        (2, ("robot", "agent", "agent", "agent", "agent", "feedback")),
        (2, ("entry", "agent", "agent", "agent", "agent", "queue"))
    ],
    7: [
        (25, ("entry", "agent", "agent", "agent", "agent", "agent", "feedback")),
        (15, ("entry", "agent", "agent", "agent", "agent", "agent", "agent")),
        (15, ("entry", "robot", "agent", "agent", "agent", "agent", "feedback")),
        (12, ("entry", "agent", "consult", "agent", "agent", "agent", "feedback")),
        (10, ("agent", "agent", "agent", "agent", "agent", "agent", "feedback")),
        (8, ("entry", "agent", "agent", "agent", "agent", "consult", "agent")),
        (6, ("entry", "robot", "agent", "agent", "agent", "agent", "agent")),
        (5, ("entry", "agent", "agent", "agent", "robot", "agent", "feedback")),
        (2, ("robot", "agent", "agent", "agent", "agent", "agent", "feedback")),
        (2, ("entry", "agent", "agent", "agent", "agent", "agent", "queue"))
    ],
    8: [
        (25, ("entry", "agent", "agent", "agent", "agent", "agent", "agent", "feedback")),
        (15, ("entry", "agent", "agent", "agent", "agent", "agent", "agent", "agent")),
        (15, ("entry", "robot", "agent", "agent", "agent", "agent", "agent", "feedback")),
        (12, ("entry", "agent", "consult", "agent", "agent", "agent", "agent", "feedback")),
        (10, ("agent", "agent", "agent", "agent", "agent", "agent", "agent", "feedback")),
        (8, ("entry", "agent", "agent", "agent", "agent", "agent", "consult", "agent")),
        (6, ("entry", "robot", "agent", "agent", "agent", "agent", "agent", "agent")),
        (5, ("entry", "agent", "agent", "agent", "agent", "robot", "agent", "feedback")),
        (2, ("robot", "agent", "agent", "agent", "agent", "agent", "agent", "feedback")),
        (2, ("entry", "agent", "agent", "agent", "agent", "agent", "agent", "queue"))
    ]
}

# =============================================================================
# 3. КОНФИГУРАЦИЯ
# =============================================================================
@dataclass
class CallConfig:
    n_calls_per_month: int = CALLS_PER_MONTH
    start_date: datetime = field(default_factory=lambda: datetime(2026, 1, 1))
    end_date: datetime = field(default_factory=lambda: datetime(2026, 12, 31, 23, 59, 59))
    output_dir: str = r"C:\Users\Александр\Documents\Проекты GitHub\contact_center-routing_analysis\1. Исходные данные (parquet)"
    skills: List[int] = field(default_factory=lambda: list(range(101, 160)))
    n_agents: int = 120
    n_trunks: int = 200
    trunk_prefix: str = "T"
    acd_id: int = 1
    seg_weights: Dict[int, float] = field(default_factory=lambda: SEG_WEIGHTS.copy())
    null_rate: float = 0.02
    outlier_rate: float = 0.005
    batch_size: int = BATCH_SIZE

# =============================================================================
# 4. ПУЛЫ VDN
# =============================================================================
def _make_vdn_pools():
    agent_vdns = [str(n) for n in random.sample(range(3000, 3999), 12)]
    agent_vdns += [str(n) for n in random.sample(range(6000, 6999), 12)]
    short_vdns = [str(n) for n in random.sample(range(5000, 5999), 8)]
    service_vdns = [str(random.randint(77000000, 77999999)) for _ in range(4)]
    robot_vdns = [str(random.randint(88000000, 88999999)) for _ in range(6)]
    feedback_vdn = "77000001"
    entry_vdns = agent_vdns + short_vdns + service_vdns
    return entry_vdns, agent_vdns, robot_vdns, feedback_vdn

VDN_ENTRY, VDN_AGENT, VDN_ROBOT, FEEDBACK_VDN = _make_vdn_pools()

# =============================================================================
# 5. ПУЛЫ РЕСУРСОВ
# =============================================================================
class AgentPool:
    def __init__(self, n: int, skills: List[int]):
        self.logins = [str(i).zfill(4) for i in range(1, n + 1)]
        self.skill_map = {login: random.choice(skills) for login in self.logins}
        self.loc_map = {login: random.randint(1, 5) for login in self.logins}

    def random(self) -> str:
        return random.choice(self.logins)

    def random_by_skill(self, skill: int) -> str:
        candidates = [login for login in self.logins if self.skill_map[login] == skill]
        return random.choice(candidates) if candidates else self.random()

class TrunkPool:
    def __init__(self, n: int, prefix: str = "T"):
        self.ids = [f"{prefix}{i:05d}" for i in range(1, n + 1)]

    def random(self) -> str:
        return random.choice(self.ids)

# =============================================================================
# 6. КАТАЛОГ 30 ЦЕПОЧЕК НА КАЖДУЮ ДЛИНУ
# Каждый базовый шаблон получает три разных навыка.
# Поэтому для каждой длины гарантировано 30 chain_id.
# =============================================================================
def build_chain_catalog(skills: List[int]):
    catalog = {}
    for length, patterns in BASE_CHAINS.items():
        chains = []
        for pattern_number, (base_weight, sequence) in enumerate(patterns, 1):
            for variant in range(3):
                skill = random.choice(skills)
                chain_number = (pattern_number - 1) * 3 + variant + 1
                chains.append({
                    "chain_id": f"L{length}_CHAIN_{chain_number:02d}",
                    "chain_types": " -> ".join(sequence),
                    "chain_skill_set": str(skill),
                    "sequence": sequence,
                    "skill": skill,
                    "weight": base_weight
                })
        if len(chains) != 30:
            raise ValueError(f"Для длины {length} создано {len(chains)} цепочек вместо 30")
        catalog[length] = chains
    return catalog

# =============================================================================
# 7. ПОСТРОИТЕЛЬ СЦЕНАРИЯ
# =============================================================================
class ScenarioBuilder:
    def __init__(self, cfg: CallConfig, agents: AgentPool, trunks: TrunkPool, catalog):
        self.cfg = cfg
        self.agents = agents
        self.trunks = trunks
        self.catalog = catalog
        self._seg_keys = list(cfg.seg_weights.keys())
        self._seg_vals = list(cfg.seg_weights.values())

    def _ts(self, dt: datetime) -> int:
        return int(dt.timestamp())

    def _rnd_phone(self) -> str:
        return "9" + "".join(random.choices("0123456789", k=9))

    def _crm_payload(self, entry_vdn: str, clid: str, dialed: str) -> str:
        return json.dumps({"entryVdn": entry_vdn, "caller": clid, "dialed": dialed}, ensure_ascii=False)

    def _anom(self, val: int) -> int:
        return int(val * random.uniform(5, 20)) if random.random() < self.cfg.outlier_rate else val

    def _maybe_null(self, val: Optional[str]) -> Optional[str]:
        return None if val is not None and random.random() < self.cfg.null_rate else val

    def _make_segment(self, kind, is_first, is_last, caller, entry_vdn, prev_agent, skill):
        cfg = self.cfg
        anslogin = None
        origlogin = prev_agent
        talk = 0
        queue = 0
        ring = 0
        acw = 0
        hold = 0
        consult = 0
        da_queued = 0
        transferred = 0
        dtmf = ""

        if kind == "entry":
            dialed = entry_vdn if is_first else random.choice(VDN_ENTRY)
            calling = self.trunks.random() if random.random() < 0.08 else caller
            queue = random.randint(1, 120) if random.random() < 0.60 else 0
            disp = random.choices([3, 5, 7], weights=[50, 15, 35])[0] if is_last else 4
            split = skill if queue > 0 else 0
        elif kind == "queue":
            dialed = entry_vdn if is_first else random.choice(VDN_ENTRY)
            calling = caller
            queue = random.randint(5, 300)
            disp = 3 if is_last else 4
            split = skill
        elif kind in ("agent", "consult"):
            dialed = random.choice(VDN_AGENT)
            calling = caller
            anslogin = self.agents.random_by_skill(skill)
            talk = self._anom(random.randint(20, 600))
            queue = random.randint(0, 90)
            ring = random.randint(1, 20)
            acw = self._anom(random.randint(5, 45))
            hold = random.randint(5, 120) if random.random() < 0.12 else 0
            consult = random.randint(10, 180) if kind == "consult" else 0
            disp = 2 if is_last else 4
            split = self.agents.skill_map.get(anslogin, skill)
            transferred = 0 if is_last else 1
        elif kind == "robot":
            dialed = random.choice(VDN_ROBOT)
            calling = self.trunks.random() if random.random() < 0.30 else caller
            queue = random.randint(0, 30)
            disp = random.choices([6, 7], weights=[70, 30])[0] if is_last else 4
            split = skill
            transferred = 0 if is_last else 1
            dtmf = "".join(random.choices("0123456789", k=random.randint(1, 6)))
        elif kind == "feedback":
            dialed = FEEDBACK_VDN
            calling = caller
            disp = random.choices([1, 3, 4, 6], weights=[10, 5, 5, 80])[0]
            split = 0
        else:
            raise ValueError(f"Неизвестный тип сегмента: {kind}")

        duration = random.randint(60, 900)

        return {
            "dialed": dialed, "calling": calling, "anslogin": anslogin,
            "origlogin": origlogin, "talk": talk, "queue": queue,
            "ring": ring, "acw": acw, "hold": hold, "consult": consult,
            "da_queued": da_queued, "disp": disp, "dur": duration,
            "split": split, "transferred": transferred, "dtmf": dtmf,
            "kind": kind
        }

    def build(self, call_id: int, start_dt: datetime, chain: Dict, segment_id_start: int):
        segments = []
        cur_dt = start_dt
        caller = self._rnd_phone()
        entry_vdn = random.choice(VDN_ENTRY)
        payload_id = hashlib.md5(f"{call_id}_{start_dt.isoformat()}".encode()).hexdigest()[:20].upper()
        prev_agent = None
        chain_types = chain["chain_types"]
        chain_skill_set = chain["chain_skill_set"]
        chain_id = chain["chain_id"]
        skill = chain["skill"]
        n_seg = len(chain["sequence"])

        for seg_num, kind in enumerate(chain["sequence"], 1):
            is_first = seg_num == 1
            is_last = seg_num == n_seg
            s = self._make_segment(kind, is_first, is_last, caller, entry_vdn, prev_agent, skill)

            if s["anslogin"]:
                prev_agent = s["anslogin"]

            segstart = self._ts(cur_dt)
            segstop = segstart + s["dur"]
            day_time = cur_dt.hour * 3600 + cur_dt.minute * 60 + cur_dt.second

            crm = self._crm_payload(entry_vdn, caller, s["dialed"]) if s["anslogin"] and random.random() < 0.65 else ""
            wrap = random.choice(["", str(random.randint(1, 9)).zfill(4)]) if s["anslogin"] else ""

            prev1 = segments[-1]["queue_skill_1"] if segments else None
            prev2 = segments[-1]["queue_skill_2"] if segments else None
            prev3 = segments[-1]["queue_skill_3"] if segments else None

            row = {
                "segment_id": segment_id_start + seg_num - 1,
                "segment_uid": random.randint(1_000_000_000, 2_000_000_000),
                "acd_id": self.cfg.acd_id,
                "call_date": cur_dt.strftime("%Y-%m-%d 00:00:00.000"),
                "day_time_sec": day_time,
                "acw_sec": s["acw"],
                "hold_sec": s["hold"],
                "agent_login": self._maybe_null(s["anslogin"]),
                "assist_flag": random.choices([0, 1], weights=[98, 2])[0] if s["anslogin"] else 0,
                "audio_flag": 0,
                "call_id": str(call_id),
                "caller_number": s["calling"],
                "conference_flag": random.choices([0, 1], weights=[95, 5])[0] if s["anslogin"] else 0,
                "consult_sec": s["consult"],
                "direct_queue_flag": s["da_queued"],
                "dialed_number": s["dialed"],
                "exit_vector": random.choice(["", str(random.randint(100, 1500))]),
                "outcome_code": s["disp"],
                "exit_priority": random.randint(1, 6),
                "exit_skill": s["split"] if s["split"] else None,
                "total_wait_sec": s["queue"] + s["ring"] + random.randint(0, 5),
                "exit_vdn": s["dialed"] if is_last else "",
                "duration_sec": s["dur"],
                "trunk_code": self.trunks.random(),
                "event_cnt_1": 0, "event_cnt_2": 0, "event_cnt_3": 0,
                "event_cnt_4": 0, "event_cnt_5": 0, "event_cnt_6": 0,
                "event_cnt_7": 0, "event_cnt_8": 0, "event_cnt_9": 0,
                "entry_vector": "",
                "entry_vdn": entry_vdn,
                "route_vdn_2": "", "route_vdn_3": "", "route_vdn_4": "",
                "route_vdn_5": "", "route_vdn_6": "", "route_vdn_7": "",
                "route_vdn_8": "", "route_vdn_9": "",
                "hold_flag": 1 if s["hold"] > 0 else 0,
                "hold_abandon_flag": random.choices([0, 1], weights=[99, 1])[0] if s["hold"] > 0 else 0,
                "wrap_code": wrap,
                "dtmf_digits": s["dtmf"],
                "observer_login": "",
                "malicious_flag": 0,
                "observe_flag": 0,
                "origin_agent_login": s["origlogin"],
                "segment_no": seg_num,
                "start_ts": segstart,
                "start_utc_ts": segstart - 3600,
                "end_ts": segstop,
                "end_utc_ts": segstop - 3600,
                "queue_skill_1": s["split"] if seg_num == 1 else prev1,
                "queue_skill_2": s["split"] if seg_num == 2 else prev2,
                "queue_skill_3": s["split"] if seg_num == 3 else prev3,
                "talk_sec": s["talk"],
                "trunk_group": random.randint(0, 100),
                "transfer_flag": s["transferred"],
                "agent_released": random.choices(["n", "y"], weights=[60, 40])[0] if s["anslogin"] else "n",
                "answer_reason_code": random.randint(0, 99) if s["anslogin"] else 0,
                "line_type_code": "",
                "exit_skill_level": random.randint(1, 16) if s["anslogin"] else 0,
                "origin_reason_code": 0,
                "net_in_sec": 0,
                "origin_hold_sec": 0,
                "global_call_uid": payload_id,
                "agent_location_id": self.agents.loc_map.get(s["anslogin"], 0) if s["anslogin"] else 0,
                "trunk_location_id": random.randint(1, 5),
                "observer_location_id": 0,
                "origin_location_id": 0,
                "wrap_code_1": wrap,
                "wrap_code_2": "", "wrap_code_3": "", "wrap_code_4": "", "wrap_code_5": "",
                "queue_sec": s["queue"],
                "ring_sec": s["ring"],
                "uui_bytes": len(crm.encode("utf-8")) if crm else 0,
                "crm_payload": crm,
                "interrupt_type": 0,
                "staffing_balance": random.choices([0, 1, 2], weights=[10, 60, 30])[0],
                "agent_skill_level": random.randint(1, 16) if s["anslogin"] else 0,
                "pref_skill_match": random.choices([0, 1, 2], weights=[10, 20, 70])[0] if s["anslogin"] else 0,
                "icr_resent_flag": 0,
                "icr_pull_reason": 0,
                "origin_attrib": "",
                "agent_attrib": "",
                "observer_attrib": "",
                "loaded_at": (cur_dt + timedelta(minutes=random.randint(1, 30))).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                "event_at": cur_dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                "segment_kind": kind,
                "chain_id": chain_id,
                "chain_types": chain_types,
                "chain_skill_set": chain_skill_set
            }
            segments.append(row)
            cur_dt += timedelta(seconds=s["dur"])

        return segments

# =============================================================================
# 8. ГЕНЕРАТОР ДАТ И ВРЕМЕНИ
# =============================================================================
class CallDataGenerator:
    def __init__(self, cfg: CallConfig):
        self.cfg = cfg
        self.agents = AgentPool(cfg.n_agents, cfg.skills)
        self.trunks = TrunkPool(cfg.n_trunks, cfg.trunk_prefix)
        self.catalog = build_chain_catalog(cfg.skills)
        self.builder = ScenarioBuilder(cfg, self.agents, self.trunks, self.catalog)

    def _random_datetime(self, year: int, month: int) -> datetime:
        days_in_month = calendar.monthrange(year, month)[1]
        day = random.randint(1, days_in_month)
        hour = random.choices(HOURS, weights=HOUR_WEIGHTS, k=1)[0]
        minute = random.randint(0, 59)
        second = random.randint(0, 59)
        return datetime(year, month, day, hour, minute, second)

    def _select_chain(self):
        n_seg = random.choices(
            population=list(self.cfg.seg_weights.keys()),
            weights=list(self.cfg.seg_weights.values()),
            k=1
        )[0]
        chains = self.catalog[n_seg]
        return random.choices(chains, weights=[c["weight"] for c in chains], k=1)[0]

    def run(self):
        output_dir = Path(self.cfg.output_dir)
        output_dir.mkdir(parents=True, exist_ok=True)
        output_path = output_dir / "2026_01_01-2026_12_31_contact_center-routing_analysis.parquet"

        writer = None
        buffer = []
        segment_id = 1
        call_id = 1
        total_segments = 0
        total_calls = 0
        year_end = self.cfg.end_date
        monthly_stats = []

        try:
            for month in range(1, 13):
                month_calls = 0
                month_segments = 0
                for _ in range(self.cfg.n_calls_per_month):
                    chain = self._select_chain()
                    max_duration = 900 * len(chain["sequence"])
                    while True:
                        start_dt = self._random_datetime(2026, month)
                        if start_dt + timedelta(seconds=max_duration) <= year_end:
                            break

                    rows = self.builder.build(call_id, start_dt, chain, segment_id)
                    buffer.extend(rows)
                    n_rows = len(rows)
                    segment_id += n_rows
                    call_id += 1
                    total_segments += n_rows
                    total_calls += 1
                    month_segments += n_rows
                    month_calls += 1

                    if len(buffer) >= self.cfg.batch_size:
                        df = pd.DataFrame(buffer)
                        table = pa.Table.from_pandas(df, preserve_index=False)
                        if writer is None:
                            writer = pq.ParquetWriter(output_path, table.schema, compression="snappy")
                        writer.write_table(table)
                        buffer.clear()

                monthly_stats.append((month, month_calls, month_segments))
                print(f"2026-{month:02d}: звонков {month_calls:,}; сегментов {month_segments:,}")

            if buffer:
                df = pd.DataFrame(buffer)
                table = pa.Table.from_pandas(df, preserve_index=False)
                if writer is None:
                    writer = pq.ParquetWriter(output_path, table.schema, compression="snappy")
                writer.write_table(table)
                buffer.clear()
        finally:
            if writer is not None:
                writer.close()

        print("\nГЕНЕРАЦИЯ ЗАВЕРШЕНА")
        print(f"Звонков: {total_calls:,}")
        print(f"Сегментов: {total_segments:,}")
        print(f"Среднее сегментов на звонок: {total_segments / total_calls:.4f}")
        print(f"Файл: {output_path}")
        print(f"Размер: {output_path.stat().st_size / (1024 ** 2):.2f} МБ")

        return output_path, monthly_stats

# =============================================================================
# 9. ЗАПУСК
# =============================================================================
if __name__ == "__main__":
    cfg = CallConfig()
    print(f"Средняя длина цепочки: {AVERAGE_SEGMENTS_PER_CALL:.2f}")
    print(f"Звонков в месяц: {cfg.n_calls_per_month:,}")
    print(f"Ожидаемо сегментов в месяц: {cfg.n_calls_per_month * AVERAGE_SEGMENTS_PER_CALL:,.0f}")
    print("Сценариев на каждую длину: 30")
    generator = CallDataGenerator(cfg)
    generator.run()
