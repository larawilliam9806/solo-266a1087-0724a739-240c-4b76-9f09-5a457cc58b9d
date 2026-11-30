"""SQLite 持久化层。

网页进程与巡检 worker 进程通过同一个 SQLite 文件共享任务状态，
因此网页服务重启（甚至停机）不会影响 worker 对任务状态的更新。
"""
import sqlite3
import json
import os
import threading
import time
import uuid
from pathlib import Path

def _data_dir() -> Path:
    """惰性解析 DATA_DIR，便于测试在 import 之后再指定数据目录。"""
    return Path(os.environ.get(
        "DATA_DIR", Path(__file__).resolve().parent.parent / "data"))


def _db_path() -> Path:
    return _data_dir() / "inspect.db"


def _output_dir() -> Path:
    return _data_dir() / "outputs"


ACTIVE_STATUSES = ("pending", "running")
TERMINAL_STATUSES = ("done", "failed", "error")

# 值班员可设置的巡检间隔范围（秒）
MIN_INTERVAL = 1.0
MAX_INTERVAL = 7 * 24 * 3600.0

# 定时巡检一律使用默认参数（与目录页手动提交表单的默认值一致）
DEFAULT_PARAMS = {
    "delay": 0.2,
    "fail_at": 0,
    "pattern": "ERROR|FATAL|Exception",
}

_SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_no TEXT UNIQUE NOT NULL,
    log_dir TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('pending','running','done','failed','error')),
    exit_code INTEGER,
    error TEXT,
    created_at REAL NOT NULL,
    started_at REAL,
    ended_at REAL,
    heartbeat_at REAL,
    pid INTEGER,
    output_file TEXT,
    params TEXT NOT NULL DEFAULT '{}',
    origin TEXT NOT NULL DEFAULT 'manual',
    schedule_due_at REAL
);

CREATE TABLE IF NOT EXISTS schedules (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    log_dir TEXT UNIQUE NOT NULL,
    interval_seconds REAL NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1,
    enabled_at REAL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS hits (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id INTEGER NOT NULL,
    seq INTEGER NOT NULL,
    file_path TEXT NOT NULL,
    line_no INTEGER NOT NULL,
    content TEXT NOT NULL,
    FOREIGN KEY(task_id) REFERENCES tasks(id)
);

-- 同一目录只允许存在一个未结束（pending/running）的巡检任务
CREATE UNIQUE INDEX IF NOT EXISTS idx_task_active_dir
    ON tasks(log_dir) WHERE status IN ('pending','running');
-- idx_task_schedule_due 依赖迁移列 schedule_due_at，统一在 init_db() 补列后创建
CREATE INDEX IF NOT EXISTS idx_tasks_created ON tasks(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_hits_task ON hits(task_id, seq);
CREATE INDEX IF NOT EXISTS idx_schedules_enabled
    ON schedules(enabled) WHERE enabled = 1;
"""

_local = threading.local()


def get_db() -> sqlite3.Connection:
    """每个线程持有一个独立连接（Flask 多线程请求与 worker 心跳线程都安全）。"""
    conn = getattr(_local, "conn", None)
    if conn is None:
        db_path = _db_path()
        output_dir = _output_dir()
        db_path.parent.mkdir(parents=True, exist_ok=True)
        output_dir.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(db_path, timeout=30, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA foreign_keys=ON")
        _local.conn = conn
    return conn


def close_db(_exc=None):
    conn = getattr(_local, "conn", None)
    if conn is not None:
        conn.close()
        _local.conn = None


def init_db():
    conn = get_db()
    conn.executescript(_SCHEMA)
    # 兼容旧库：缺列/缺索引时补上
    cols = {r["name"] for r in conn.execute("PRAGMA table_info(tasks)").fetchall()}
    if "params" not in cols:
        conn.execute("ALTER TABLE tasks ADD COLUMN params TEXT NOT NULL DEFAULT '{}'")
    if "origin" not in cols:
        conn.execute(
            "ALTER TABLE tasks ADD COLUMN origin TEXT NOT NULL DEFAULT 'manual'"
        )
    if "schedule_due_at" not in cols:
        conn.execute("ALTER TABLE tasks ADD COLUMN schedule_due_at REAL")
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_task_schedule_due "
        "ON tasks(log_dir, schedule_due_at) WHERE schedule_due_at IS NOT NULL"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_schedules_enabled "
        "ON schedules(enabled) WHERE enabled = 1"
    )
    conn.commit()


def new_task_no() -> str:
    return "insp-" + time.strftime("%Y%m%d%H%M%S") + "-" + uuid.uuid4().hex[:8]


def output_path_for(task_no: str) -> Path:
    return _output_dir() / f"{task_no}.log"


def get_active_task(log_dir: str):
    conn = get_db()
    cur = conn.execute(
        "SELECT * FROM tasks WHERE log_dir=? AND status IN ('pending','running') "
        "ORDER BY id LIMIT 1",
        (log_dir,),
    )
    return cur.fetchone()


def get_task_by_no(task_no: str):
    return get_db().execute("SELECT * FROM tasks WHERE task_no=?", (task_no,)).fetchone()


def get_latest_task(log_dir: str | None = None):
    conn = get_db()
    if log_dir:
        cur = conn.execute(
            "SELECT * FROM tasks WHERE log_dir=? ORDER BY id DESC LIMIT 1", (log_dir,)
        )
    else:
        cur = conn.execute("SELECT * FROM tasks ORDER BY id DESC LIMIT 1")
    return cur.fetchone()


def create_task(log_dir: str, params: dict | None = None,
                origin: str = "manual", schedule_due_at: float | None = None):
    """创建巡检任务；若该目录已有未结束任务则直接返回原任务（去重）。

    origin: 'manual'（值班员手动提交）或 'scheduled'（定时巡检补跑）。
    schedule_due_at: 本任务所锚定的定时应跑时刻（epoch 秒）。
    """
    conn = get_db()
    existing = get_active_task(log_dir)
    if existing:
        return existing, False
    task_no = new_task_no()
    out = output_path_for(task_no)
    try:
        conn.execute(
            "INSERT INTO tasks(task_no, log_dir, status, created_at, output_file, "
            "params, origin, schedule_due_at) "
            "VALUES(?,?,'pending',?,?,?,?,?)",
            (task_no, log_dir, time.time(), str(out),
             json.dumps(params or {}, ensure_ascii=False), origin, schedule_due_at),
        )
        conn.commit()
    except sqlite3.IntegrityError:
        # 并发下唯一部分索引兜底（同目录 active 冲突或同应跑时点重复）
        conn.rollback()
        return get_active_task(log_dir), False
    out.touch()
    return get_task_by_no(task_no), True


def is_default_params(params: dict | None) -> bool:
    """判断参数是否与定时巡检的默认参数一致。"""
    if not params:
        return False
    try:
        return (
            float(params.get("delay", -1)) == float(DEFAULT_PARAMS["delay"])
            and int(params.get("fail_at", -1)) == int(DEFAULT_PARAMS["fail_at"])
            and str(params.get("pattern", "")) == str(DEFAULT_PARAMS["pattern"])
        )
    except (TypeError, ValueError):
        return False


# ---------------------------------------------------------------- 定时安排
def get_schedule(log_dir: str):
    return get_db().execute(
        "SELECT * FROM schedules WHERE log_dir=?", (log_dir,)
    ).fetchone()


def list_schedules(enabled_only: bool = False):
    conn = get_db()
    if enabled_only:
        return conn.execute(
            "SELECT * FROM schedules WHERE enabled=1 ORDER BY id"
        ).fetchall()
    return conn.execute("SELECT * FROM schedules ORDER BY id").fetchall()


def upsert_schedule(log_dir: str, interval_seconds: float, now: float | None = None):
    """为目录设置间隔并启用定时巡检（重新启用/改间隔都会从当前时刻重新计时）。"""
    conn = get_db()
    ts = time.time() if now is None else now
    conn.execute(
        "INSERT INTO schedules(log_dir, interval_seconds, enabled, enabled_at, "
        "created_at, updated_at) VALUES(?, ?, 1, ?, ?, ?) "
        "ON CONFLICT(log_dir) DO UPDATE SET "
        "interval_seconds=excluded.interval_seconds, enabled=1, "
        "enabled_at=excluded.enabled_at, updated_at=excluded.updated_at",
        (log_dir, interval_seconds, ts, ts, ts),
    )
    conn.commit()
    return get_schedule(log_dir)


def disable_schedule(log_dir: str, now: float | None = None):
    """停用定时巡检，并撤销该目录所有尚未开扫（pending）的定时任务。

    手动任务与已开扫（running）的定时巡检不受影响，照常完成。
    """
    conn = get_db()
    ts = time.time() if now is None else now
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            "UPDATE schedules SET enabled=0, updated_at=? WHERE log_dir=?",
            (ts, log_dir),
        )
        pending = conn.execute(
            "SELECT output_file FROM tasks "
            "WHERE log_dir=? AND status='pending' AND origin='scheduled'",
            (log_dir,),
        ).fetchall()
        conn.execute(
            "DELETE FROM tasks WHERE log_dir=? AND status='pending' "
            "AND origin='scheduled'",
            (log_dir,),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    for row in pending:  # 这些任务从未开扫，删掉对应的空输出文件
        try:
            p = Path(row["output_file"])
            if p.exists() and p.stat().st_size == 0:
                p.unlink()
        except OSError:
            pass
    return get_schedule(log_dir)


def latest_due_at(schedule, now: float) -> float | None:
    """按 enabled_at 与间隔即时推算最近一个已到期的应跑时刻（不含未来时点）。"""
    if not schedule or not schedule["enabled"] or not schedule["enabled_at"]:
        return None
    base = schedule["enabled_at"]
    interval = float(schedule["interval_seconds"])
    if interval <= 0 or now < base:
        return None
    elapsed = now - base
    k = int(elapsed // interval)
    if k < 1:  # 启用后还没满一个间隔
        return None
    return base + k * interval


def due_already_covered(log_dir: str, due_at: float) -> bool:
    """该应跑时点是否已经锚定到某个任务（含手动任务）。"""
    row = get_db().execute(
        "SELECT 1 FROM tasks WHERE log_dir=? AND schedule_due_at=? LIMIT 1",
        (log_dir, due_at),
    ).fetchone()
    return row is not None


def scheduler_tick(now: float | None = None) -> int:
    """worker 空闲时调用：为每个启用中的目录补最近一次到期巡检。

    - worker 忙碌或停机错过多个时点，只补最近一次；
    - 同目录已有未结束任务（含到期前已开扫的手动任务）时跳过，等它结束；
    - 已被任一任务锚定的时点不重复建任务；
    返回本次新建的定时任务数。
    """
    conn = get_db()
    ts = time.time() if now is None else now
    created = 0
    for sch in conn.execute(
        "SELECT * FROM schedules WHERE enabled=1 ORDER BY id"
    ).fetchall():
        due_at = latest_due_at(sch, ts)
        if due_at is None:
            continue
        if due_already_covered(sch["log_dir"], due_at):
            continue
        if get_active_task(sch["log_dir"]) is not None:
            continue  # 忙碌：等当前任务结束后的下一次 tick 再补
        try:
            _, ok = create_task(
                sch["log_dir"], dict(DEFAULT_PARAMS),
                origin="scheduled", schedule_due_at=due_at,
            )
        except sqlite3.IntegrityError:
            continue
        if ok:
            created += 1
    return created


def get_latest_scheduled_run(log_dir: str):
    """该目录最近一次定时巡检（含手动任务锚定的应跑时点）。"""
    return get_db().execute(
        "SELECT * FROM tasks WHERE log_dir=? AND schedule_due_at IS NOT NULL "
        "ORDER BY schedule_due_at DESC, id DESC LIMIT 1",
        (log_dir,),
    ).fetchone()


def get_latest_scheduled_runs():
    """批量返回各目录最近一次定时巡检，返回 {log_dir: row}。"""
    conn = get_db()
    rows = conn.execute(
        "SELECT t.* FROM tasks t "
        "JOIN (SELECT log_dir, MAX(schedule_due_at) AS m "
        "      FROM tasks WHERE schedule_due_at IS NOT NULL GROUP BY log_dir) g "
        "ON t.log_dir=g.log_dir AND t.schedule_due_at=g.m"
    ).fetchall()
    return {r["log_dir"]: r for r in rows}


def claim_next_task(pid: int, now: float | None = None):
    """原子地认领一个最老的 pending 任务并置为 running（即“开扫”）。

    开扫时的定时锚定规则：
    - scheduled 任务：保持建任务时已锚定的应跑时点；
    - 手动任务且参数为默认参数：若该目录已有到期未补的应跑时点，把最近的
      应跑时点记到本任务下（一个时点最多关联一个任务）；
    - 手动任务用了其他参数，或在到期前就开扫：不锚定，等它结束后由
      scheduler_tick 另行补跑。
    """
    conn = get_db()
    ts = time.time() if now is None else now
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = conn.execute(
            "SELECT * FROM tasks WHERE status='pending' ORDER BY id LIMIT 1"
        ).fetchone()
        if row is None:
            conn.commit()
            return None
        due_at = row["schedule_due_at"]
        if due_at is None and row["origin"] == "manual":
            try:
                params = json.loads(row["params"] or "{}")
            except json.JSONDecodeError:
                params = {}
            if is_default_params(params):
                sch = conn.execute(
                    "SELECT * FROM schedules WHERE log_dir=? AND enabled=1",
                    (row["log_dir"],),
                ).fetchone()
                candidate = latest_due_at(sch, ts)
                if candidate is not None and not due_already_covered(
                    row["log_dir"], candidate
                ):
                    due_at = candidate
        conn.execute(
            "UPDATE tasks SET status='running', started_at=?, pid=?, heartbeat_at=?, "
            "schedule_due_at=COALESCE(schedule_due_at, ?) WHERE id=?",
            (ts, pid, ts, due_at, row["id"]),
        )
        # 清理上一次异常中断可能残留的命中记录，重新扫描
        conn.execute("DELETE FROM hits WHERE task_id=?", (row["id"],))
        conn.commit()
    except sqlite3.IntegrityError:
        # 极端并发下应跑时点已被别的任务锚定：放弃锚定，任务本身照常开扫
        conn.rollback()
        conn.execute("BEGIN IMMEDIATE")
        row2 = conn.execute(
            "SELECT * FROM tasks WHERE id=?", (row["id"],)
        ).fetchone()
        if row2 is None or row2["status"] != "pending":
            conn.commit()
            return claim_next_task(pid, ts)
        conn.execute(
            "UPDATE tasks SET status='running', started_at=?, pid=?, heartbeat_at=? "
            "WHERE id=?",
            (ts, pid, ts, row2["id"]),
        )
        conn.execute("DELETE FROM hits WHERE task_id=?", (row2["id"],))
        conn.commit()
        return get_task_by_no(row2["task_no"])
    except Exception:
        conn.rollback()
        raise
    return get_task_by_no(row["task_no"])


def heartbeat(task_id: int, pid: int):
    conn = get_db()
    conn.execute(
        "UPDATE tasks SET heartbeat_at=?, pid=? WHERE id=?",
        (time.time(), pid, task_id),
    )
    conn.commit()


def add_hit(task_id: int, seq: int, file_path: str, line_no: int, content: str):
    conn = get_db()
    conn.execute(
        "INSERT INTO hits(task_id, seq, file_path, line_no, content) "
        "VALUES(?,?,?,?,?)",
        (task_id, seq, file_path, line_no, content),
    )
    conn.commit()


def list_hits(task_id: int, limit: int, offset: int):
    conn = get_db()
    total = conn.execute(
        "SELECT COUNT(*) AS c FROM hits WHERE task_id=?", (task_id,)
    ).fetchone()["c"]
    rows = conn.execute(
        "SELECT * FROM hits WHERE task_id=? ORDER BY seq LIMIT ? OFFSET ?",
        (task_id, limit, offset),
    ).fetchall()
    return rows, total


def finish_task(task_id: int, status: str, exit_code: int | None, error: str | None):
    conn = get_db()
    conn.execute(
        "UPDATE tasks SET status=?, exit_code=?, error=?, ended_at=?, heartbeat_at=NULL "
        "WHERE id=?",
        (status, exit_code, error, time.time(), task_id),
    )
    conn.commit()


def reset_interrupted() -> int:
    """worker 启动时调用：把上次 worker 被强杀而残留在 running 的任务重新排队。"""
    conn = get_db()
    conn.execute("BEGIN IMMEDIATE")
    try:
        rows = conn.execute(
            "SELECT id FROM tasks WHERE status='running'"
        ).fetchall()
        ids = [r["id"] for r in rows]
        if ids:
            conn.executemany(
                "UPDATE tasks SET status='pending', pid=NULL, started_at=NULL, "
                "heartbeat_at=NULL WHERE id=?",
                [(i,) for i in ids],
            )
            conn.executemany("DELETE FROM hits WHERE task_id=?", [(i,) for i in ids])
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return len(ids)
