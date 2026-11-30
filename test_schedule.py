#!/usr/bin/env python3
"""定时巡检功能端到端测试（仅用标准库，python -I 运行）。

覆盖需求：
1. 启用后每过一个间隔按默认参数巡检；
2. worker 忙碌/停机错过多个时点，重新空闲只补最近一次；
3. 首次进入 running 才算开扫；
4. 同目录默认参数手动任务开扫时锚定最近到期未补时点；
5. 手动任务到期前已开扫、或用了其他参数：结束后再补跑；
6. 停用撤销未开扫定时安排，手动任务与已开扫定时任务照常完成；
7. 一个应跑时点最多关联一个任务，worker 重启后仍指向原任务号；
8. 目录页能取到最近一次定时巡检的应跑时刻与任务链接；
9. HTTP API（走标准库 flask 垫片）与真实 worker 进程协同。
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "app"))

# 测试在 main() 内通过环境变量指定 DATA_DIR/LOG_ROOT，导入 storage 后这些变量
# 在首次 get_db() 时才被读取，因此模块级导入是安全的。
import storage  # noqa: E402

PASS, FAIL = 0, 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✓ {name}")
    else:
        FAIL += 1
        print(f"  ✗ {name} {detail}")


def http(method, url, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())
    except urllib.error.URLError:
        return 0, {}


def wait_until(desc, fn, timeout=15):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = fn()
        if last:
            return last
        time.sleep(0.2)
    raise AssertionError(f"等待超时: {desc} (last={last})")


def drain_pending(pid=7777):
    """把全局所有 pending 任务依次认领并标记完成，让后续测试拿到干净状态。"""
    n = 0
    while True:
        row = storage.claim_next_task(pid)
        if row is None:
            return n
        storage.finish_task(row["id"], "done", 0, None)
        n += 1


def reset_db():
    """清空库内业务数据，让每个测试段在互不干扰的干净状态下运行。"""
    conn = storage.get_db()
    conn.execute("DELETE FROM hits")
    conn.execute("DELETE FROM tasks")
    conn.execute("DELETE FROM schedules")
    conn.commit()


def main():
    tmp = Path(tempfile.mkdtemp(prefix="sched-test-"))
    data_dir = tmp / "data"
    log_root = tmp / "logs"
    dir_a = log_root / "service-a"
    dir_b = log_root / "service-b"
    dir_a.mkdir(parents=True)
    dir_b.mkdir(parents=True)
    (dir_a / "app.log").write_text("INFO ok\nERROR boom\nFATAL dead\n", encoding="utf-8")
    (dir_b / "gw.log").write_text("all good\n", encoding="utf-8")
    os.environ["DATA_DIR"] = str(data_dir)
    os.environ["LOG_ROOT"] = str(log_root)
    os.environ["INSPECT_SCRIPT"] = str(ROOT / "scripts" / "inspect_logs.py")
    os.environ["WORKER_POLL_INTERVAL"] = "0.2"

    storage.init_db()
    A, B = str(dir_a), str(dir_b)
    default = dict(storage.DEFAULT_PARAMS)
    custom = {"delay": 0.0, "fail_at": 0, "pattern": "INFO"}
    t0 = time.time()

    print("\n== 1. 启用时刻与应跑时点推算 ==")
    storage.upsert_schedule(A, 10.0, now=1000.0)
    sch = storage.get_schedule(A)
    check("间隔已保存且启用", sch["enabled"] == 1 and sch["interval_seconds"] == 10.0)
    check("未到一个间隔无应跑时点", storage.latest_due_at(sch, 1009.9) is None)
    check("满一个间隔得到应跑时刻", storage.latest_due_at(sch, 1010.0) == 1010.0)
    check("错过多个时点只取最近一个", storage.latest_due_at(sch, 1035.0) == 1030.0)

    print("\n== 2. scheduler_tick：补最近一次，默认参数，锚定时点 ==")
    n = storage.scheduler_tick(now=1035.0)
    check("tick 新建 1 个定时任务", n == 1)
    task = storage.get_active_task(A)
    check("任务初始 pending", task is not None and task["status"] == "pending")
    check("origin=scheduled", task["origin"] == "scheduled")
    check("锚定最近应跑时点 1030", task["schedule_due_at"] == 1030.0)
    check("使用默认参数", json.loads(task["params"]) == default)
    n2 = storage.scheduler_tick(now=1036.0)
    check("重复 tick 不会重复建任务", n2 == 0)

    print("\n== 3. 开扫（claim）后时点仍指向原任务；同目录忙碌跳过 ==")
    claimed = storage.claim_next_task(999, now=1036.0)
    check("claim 到该任务并置 running", claimed["id"] == task["id"]
          and claimed["status"] == "running")
    check("running 后仍锚定 1030", claimed["schedule_due_at"] == 1030.0)
    n3 = storage.scheduler_tick(now=1045.0)  # 1040 时点已到期，但任务忙碌
    check("忙碌期间 tick 不新建任务", n3 == 0)
    storage.finish_task(task["id"], "done", 0, None)
    n4 = storage.scheduler_tick(now=1045.0)
    check("重新空闲只补最近一次（1040，而非 1030/1040 两个）", n4 == 1)
    task2 = storage.get_active_task(A)
    check("补跑任务锚定 1040", task2["schedule_due_at"] == 1040.0
          and task2["origin"] == "scheduled")
    storage.finish_task(task2["id"], "done", 0, None)

    print("\n== 4. 一个应跑时点最多关联一个任务（唯一约束） ==")
    t_manual, created = storage.create_task(A, default)
    check("手动任务可创建", created and t_manual["schedule_due_at"] is None)
    claimed_m = storage.claim_next_task(999, now=1055.0)  # 最近时点 1050
    check("默认参数手动任务开扫时锚定到期时点 1050",
          claimed_m["id"] == t_manual["id"]
          and claimed_m["schedule_due_at"] == 1050.0)
    storage.finish_task(t_manual["id"], "done", 0, None)
    n5 = storage.scheduler_tick(now=1056.0)
    check("1050 已被手动任务覆盖，不再补跑", n5 == 0)
    # 直接验证 DB 唯一约束
    dup, ok = storage.create_task(A, default, origin="scheduled",
                                  schedule_due_at=1050.0)
    check("同时点第二个任务无法锚定（去重/约束兜底）", ok is False)

    print("\n== 5. 手动任务在到期前已开扫：结束后再补跑 ==")
    reset_db()
    storage.upsert_schedule(A, 10.0, now=2000.0)
    early, created = storage.create_task(A, default)
    check("手动任务已创建", created)
    claimed_e = storage.claim_next_task(999, now=2005.0)  # 还没到 2010
    check("到期前开扫不锚定任何时点",
          claimed_e["id"] == early["id"]
          and claimed_e["schedule_due_at"] is None)
    check("未到一个间隔：tick 不建任务",
          storage.scheduler_tick(now=2005.0) == 0)
    check("忙碌期间即使已到点也跳过",
          storage.scheduler_tick(now=2012.0) == 0)
    storage.finish_task(early["id"], "done", 0, None)
    n7 = storage.scheduler_tick(now=2015.0)
    check("手动任务结束后补跑定时任务", n7 == 1)
    catchup = storage.get_active_task(A)
    check("补跑锚定最近时点 2010", catchup["schedule_due_at"] == 2010.0
          and catchup["origin"] == "scheduled")
    storage.finish_task(catchup["id"], "done", 0, None)

    print("\n== 6. 手动任务用了其他参数：不锚定，结束后补跑 ==")
    reset_db()
    storage.upsert_schedule(A, 10.0, now=3000.0)
    custom_task, created = storage.create_task(A, custom)
    check("自定义参数手动任务已创建", created)
    claimed_c = storage.claim_next_task(999, now=3005.0)
    check("自定义参数任务开扫不锚定时点",
          claimed_c["id"] == custom_task["id"]
          and claimed_c["schedule_due_at"] is None)
    storage.finish_task(custom_task["id"], "done", 0, None)
    # 3000 起、间隔 10；now=3025 最近时点 3020
    n8 = storage.scheduler_tick(now=3025.0)
    check("结束后按默认参数补跑", n8 == 1)
    cu = storage.get_active_task(A)
    check("补跑任务是默认参数 + scheduled",
          cu["origin"] == "scheduled" and json.loads(cu["params"]) == default
          and cu["schedule_due_at"] == 3020.0)
    storage.finish_task(cu["id"], "done", 0, None)

    print("\n== 7. 停用：撤销未开扫定时安排，手动/已开扫任务不受影响 ==")
    reset_db()
    # 7a. 未开扫的 pending 定时任务被撤销
    storage.upsert_schedule(A, 10.0, now=4000.0)
    storage.scheduler_tick(now=4015.0)  # 到期时点 4010
    pending_sched = storage.get_active_task(A)
    check("停用前存在 pending 定时任务",
          pending_sched["status"] == "pending"
          and pending_sched["origin"] == "scheduled"
          and pending_sched["schedule_due_at"] == 4010.0)
    storage.disable_schedule(A, now=4016.0)
    check("schedule 标记停用", storage.get_schedule(A)["enabled"] == 0)
    check("pending 定时任务已撤销",
          storage.get_task_by_no(pending_sched["task_no"]) is None)
    check("停用后 tick 不再为该目录建任务",
          storage.scheduler_tick(now=4030.0) == 0)
    # 7b. 停用期间手动任务照常提交与完成
    manual_a, created = storage.create_task(A, custom)
    check("停用期间手动任务仍可创建", created)
    md = storage.claim_next_task(999, now=4031.0)
    check("停用期间手动任务可正常开扫",
          md["id"] == manual_a["id"] and md["status"] == "running")
    storage.finish_task(manual_a["id"], "done", 0, None)
    # 7c. 已开扫（running）的定时任务不受停用影响
    reset_db()
    storage.upsert_schedule(A, 10.0, now=5000.0)
    storage.scheduler_tick(now=5015.0)
    running_a = storage.claim_next_task(999, now=5016.0)
    check("定时任务已开扫", running_a["status"] == "running"
          and running_a["schedule_due_at"] == 5010.0)
    storage.disable_schedule(A, now=5017.0)
    still = storage.get_task_by_no(running_a["task_no"])
    check("停用不影响已开扫定时任务", still["status"] == "running"
          and still["schedule_due_at"] == 5010.0)
    storage.finish_task(running_a["id"], "done", 0, None)

    print("\n== 8. worker 重启后仍指向原任务号（reset_interrupted 保留锚定） ==")
    reset_db()
    storage.upsert_schedule(A, 10.0, now=6000.0)
    storage.scheduler_tick(now=6015.0)
    r = storage.claim_next_task(999, now=6016.0)
    check("定时任务已开扫", r["status"] == "running")
    no_before, due_before = r["task_no"], r["schedule_due_at"]
    reset_n = storage.reset_interrupted()  # 模拟 worker 被强杀后重启
    check("残留 running 被重置为 pending", reset_n == 1)
    r2 = storage.claim_next_task(888, now=6020.0)
    check("重启后仍是同一个任务号", r2["task_no"] == no_before)
    check("重启后应跑时点锚定不变", r2["schedule_due_at"] == due_before)
    storage.finish_task(r2["id"], "done", 0, None)

    print("\n== 9. 最近一次定时巡检查询（目录页数据源） ==")
    latest = storage.get_latest_scheduled_run(A)
    check("可查到最近定时巡检任务号",
          latest is not None and latest["task_no"] == no_before)
    check("返回应跑时刻", latest["schedule_due_at"] == due_before)
    bulk = storage.get_latest_scheduled_runs()
    check("批量查询按目录索引",
          A in bulk and bulk[A]["task_no"] == no_before)

    print("\n== 10. 重新启用从当前时刻重新计时 ==")
    storage.disable_schedule(A, now=7000.0)
    storage.upsert_schedule(A, 5.0, now=7100.0)
    sch2 = storage.get_schedule(A)
    check("重新启用更新间隔与 enabled_at",
          sch2["interval_seconds"] == 5.0 and sch2["enabled_at"] == 7100.0)
    check("新周期未到点不触发", storage.latest_due_at(sch2, 7104.0) is None)
    check("新周期到点触发", storage.latest_due_at(sch2, 7105.0) == 7105.0)

    # ---------------------------------------------------------------- HTTP + 真实 worker
    print("\n== 11. HTTP API + 真实 worker 进程协同 ==")
    reset_db()
    worker = subprocess.Popen(
        [sys.executable, "-I", str(ROOT / "app" / "worker.py")],
        env={**os.environ}, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True,
    )
    # 用垫片启动网页（无 Flask 环境也能跑）
    web = subprocess.Popen(
        [sys.executable, "-I", str(ROOT / "run_local.py")],
        env={**os.environ, "PORT": "8765"},
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    base = "http://127.0.0.1:8765"
    try:
        ready = False
        deadline = time.time() + 15
        while time.time() < deadline:
            if web.poll() is not None:
                print("网页进程退出码:", web.poll())
                print(web.stdout.read())
                break
            if http("GET", base + "/healthz")[0] == 200:
                ready = True
                break
            time.sleep(0.3)
        if not ready:
            raise AssertionError("网页未就绪")

        code, data = http("POST", base + "/api/schedules",
                          {"log_dir": "service-a", "interval_seconds": 1})
        check("启用定时安排 API", code == 201 and data["schedule"]["enabled"] == 1
              and data["schedule"]["interval_seconds"] == 1.0, str(data))
        code, data = http("POST", base + "/api/schedules",
                          {"log_dir": "service-a", "interval_seconds": 0})
        check("非法间隔被拒", code == 400, str(data))
        code, data = http("GET", base + "/api/schedules")
        check("定时安排列表可查", code == 200
              and any(s["log_dir"] == A for s in data["schedules"]))

        # 等 worker 跑完至少一次定时巡检
        def scheduled_done():
            _, d = http("GET", base + "/api/schedules")
            run = d["latest_runs"].get("service-a")
            if run and run["status"] == "done":
                return run
            return None
        run = wait_until("定时巡检被 worker 执行完成", scheduled_done, timeout=20)
        check("目录页数据含应跑时刻与任务链接",
              run["task_no"].startswith("insp-") and run["schedule_due_at"] > 0,
              str(run))

        # 任务详情 API 可查同一任务号
        code, data = http("GET", base + f"/api/tasks/{run['task_no']}")
        check("任务详情 API 指向同一任务号", code == 200
              and data["task"]["task_no"] == run["task_no"]
              and data["task"]["schedule_due_at"] == run["schedule_due_at"])
        check("定时任务命中已入库", data["task"]["hit_total"] >= 2,
              str(data["task"]))

        # 停用 API：未开扫的定时安排被撤销
        code, data = http("POST", base + "/api/schedules/disable",
                          {"log_dir": "service-a"})
        check("停用 API", code == 200 and data["schedule"]["enabled"] == 0)
        time.sleep(1.5)
        _, d = http("GET", base + "/api/tasks/latest?log_dir=service-a")
        check("停用后没有遗留 active 定时任务",
              d["task"] is None or d["task"]["status"] in
              ("done", "failed", "error"), str(d))
    finally:
        web.terminate()
        worker.terminate()
        try:
            wout = worker.wait(timeout=10)
        except subprocess.TimeoutExpired:
            worker.kill()
            wout = worker.wait()
        try:
            web.wait(timeout=10)
        except subprocess.TimeoutExpired:
            web.kill()
            web.wait()

    print(f"\n结果：{PASS} 通过，{FAIL} 失败")
    shutil.rmtree(tmp, ignore_errors=True)
    sys.exit(1 if FAIL else 0)


if __name__ == "__main__":
    main()
