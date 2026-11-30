// 目录选择页：查询每个目录最近一次巡检、定时安排，并启动/复用任务
const latestCells = document.querySelectorAll(".latest");
const scheduleCells = document.querySelectorAll(".schedule");
const scheduledCells = document.querySelectorAll(".scheduled-latest");

function statusBadge(status) {
  return `<span class="badge badge-${status}">${status}</span>`;
}

function fmtTime(ts) {
  if (!ts) return "-";
  return new Date(ts * 1000).toLocaleString("zh-CN", { hour12: false });
}

async function loadLatest() {
  for (const cell of latestCells) {
    const rel = cell.dataset.rel;
    try {
      const q = rel ? `?log_dir=${encodeURIComponent(rel)}` : "";
      const resp = await fetch(`/api/tasks/latest${q}`);
      const data = await resp.json();
      if (data.task) {
        const t = data.task;
        cell.innerHTML =
          `<a class="link" href="/tasks/${t.task_no}">${statusBadge(t.status)}</a> ` +
          `<span style="color:#6b7280">${t.task_no}</span>`;
      } else {
        cell.innerHTML = `<span style="color:#9ca3af">从未巡检</span>`;
      }
    } catch (err) {
      cell.textContent = "查询失败";
    }
  }
}
loadLatest();

function scheduleControls(rel, sched) {
  const val = sched ? sched.interval_seconds : 60;
  return `
    <div class="sch-form">
      <input type="number" class="sch-interval" min="1" step="1" value="${val}"
             title="巡检间隔（秒）">
      <span class="sch-unit">秒</span>
      <button class="sch-enable" data-rel="${rel}">${sched && sched.enabled ? "更新间隔" : "启用"}</button>
      ${sched && sched.enabled
        ? `<button class="small sch-disable" data-rel="${rel}">停用</button>`
        : ""}
    </div>`;
}

function scheduleState(sched) {
  if (!sched) return `<span style="color:#9ca3af">未启用</span>`;
  if (sched.enabled) {
    return `<span class="badge badge-running">已启用</span>
            <div class="sch-meta">间隔 ${sched.interval_seconds}s<br>
            启用时刻 ${fmtTime(sched.enabled_at)}</div>`;
  }
  return `<span class="badge badge-failed">已停用</span>
          <div class="sch-meta">原间隔 ${sched.interval_seconds}s</div>`;
}

async function loadSchedules() {
  let data;
  try {
    const resp = await fetch("/api/schedules");
    data = await resp.json();
  } catch (err) {
    scheduleCells.forEach((c) => (c.textContent = "查询失败"));
    scheduledCells.forEach((c) => (c.textContent = "查询失败"));
    return;
  }
  const byRel = {};
  for (const s of data.schedules || []) byRel[s.log_dir] = s;
  const runs = data.latest_runs || {};

  scheduleCells.forEach((cell) => {
    const rel = cell.dataset.rel;
    cell.innerHTML = scheduleControls(rel, byRel[rel]) +
      `<div class="sch-state">${scheduleState(byRel[rel])}</div>`;
  });

  scheduledCells.forEach((cell) => {
    const run = runs[cell.dataset.rel];
    if (!run) {
      cell.innerHTML = `<span style="color:#9ca3af">尚无定时巡检</span>`;
      return;
    }
    const tag = run.origin === "scheduled" ? "定时" : "手动代跑";
    cell.innerHTML =
      `<div>${fmtTime(run.schedule_due_at)}</div>` +
      `<a class="link" href="/tasks/${run.task_no}">${statusBadge(run.status)} ` +
      `<span style="color:#6b7280">${run.task_no}</span></a> ` +
      `<span class="sch-origin">${tag}</span>`;
  });

  document.querySelectorAll(".sch-enable").forEach((btn) => {
    btn.addEventListener("click", () => postSchedule(btn, false));
  });
  document.querySelectorAll(".sch-disable").forEach((btn) => {
    btn.addEventListener("click", () => postSchedule(btn, true));
  });
}
loadSchedules();

async function postSchedule(btn, disable) {
  const rel = btn.dataset.rel;
  const row = btn.closest("tr");
  const intervalInput = row.querySelector(".sch-interval");
  const body = disable
    ? { log_dir: rel }
    : { log_dir: rel, interval_seconds: parseFloat(intervalInput.value) };
  btn.disabled = true;
  try {
    const resp = await fetch(disable ? "/api/schedules/disable" : "/api/schedules", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    const data = await resp.json();
    if (!resp.ok) {
      alert(data.description || "操作失败");
      return;
    }
    await loadSchedules();
  } catch (err) {
    alert(`请求失败: ${err}`);
  } finally {
    btn.disabled = false;
  }
}

let selectedRel = null;
const launchCard = document.getElementById("launch-card");
const selectedDirEl = document.getElementById("selected-dir");
const startMsg = document.getElementById("start-msg");

document.querySelectorAll(".select-btn").forEach((btn) => {
  btn.addEventListener("click", () => {
    selectedRel = btn.dataset.rel;
    selectedDirEl.textContent = btn.dataset.name || "(根目录)";
    launchCard.hidden = false;
    startMsg.textContent = "";
    launchCard.scrollIntoView({ behavior: "smooth" });
  });
});

document.getElementById("start-btn").addEventListener("click", async () => {
  if (selectedRel === null) return;
  const body = {
    log_dir: selectedRel,
    delay: parseFloat(document.getElementById("delay").value || "0"),
    fail_at: parseInt(document.getElementById("fail-at").value || "0", 10),
    pattern: document.getElementById("pattern").value,
  };
  startMsg.className = "msg";
  startMsg.textContent = "提交中…";
  try {
    const resp = await fetch("/api/tasks", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    const data = await resp.json();
    if (!resp.ok) {
      startMsg.className = "msg err";
      startMsg.textContent = data.description || "启动失败";
      return;
    }
    startMsg.className = "msg ok";
    startMsg.textContent = data.created
      ? "已创建新巡检任务，正在跳转…"
      : "该目录已有未结束的巡检，复用原任务，正在跳转…";
    setTimeout(() => {
      window.location.href = `/tasks/${data.task.task_no}`;
    }, 600);
  } catch (err) {
    startMsg.className = "msg err";
    startMsg.textContent = `请求失败: ${err}`;
  }
});
