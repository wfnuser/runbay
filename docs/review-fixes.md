# PR #10 Review Blocking 项修复说明

本文记录项目主导者对 `a7a7bf9` 的 review 中 5 个 blocking correctness / methodology 问题的分析、修复与验证方式。修复按「线上运行时」与「线下评测」两条链路划分，逐条交付。

## 1. 背景与范围

review 将问题分成两组：

- **线上（online / runtime）**：`runbayd` daemon 处理真实提交请求的路径。涉及 blocker #1、#3、#4、#5。
- **线下（offline / evaluation）**：`runbay-scheduler` 的离散事件模拟器与 `beta-bench/artifacts/` 产物。涉及 blocker #2。

修复约束：每个 blocker 独立修改、独立验证；由维护者在 WSL（Linux）上执行编译与测试，本机 Windows 因 `runbay-sandbox` 的 Unix-only API 无法完整编译。

## 2. 两条链路怎么工作

### 2.1 线上：daemon 运行时

一次提交从 HTTP 入口到 ledger 落盘的完整链路：

```
submit
  → register_submit(meta, depth, cap, now, enforced)
      · note_activity(cluster)，inflight_by_cluster += 1
      · evaluate() 计算 score / rem_ttl / est_wait → admit | defer | reject
      · log_decision() → decisions.jsonl
  → DispatchQueue.push(entry) + dispatch_notify.notify_one()
  → dispatch_loop（200ms tick 或 notify 唤醒）
      · note_queue_depth() + aimd_tick()      # Active 模式
      · escalate_due()                        # defer 到期强制入队
      · aimd_admit_dispatch()                 # AIMD 逻辑并发闸门
      · pop_free_slot() + try_acquire_owned() # 物理 semaphore
      · pick_best() → score_with(meta, now, rem, slot, enqueued_at)
      · log_dispatch() → ticket 发给等待的 run task
  → run task
      · SlotGuard 持有 permit + slot
      · MVCC pin_snapshot / fork_branch
      · gateway token → sandbox 进程 → on_gateway_call() 记录 cache telemetry
      · finalize_run() → log_actual() → actual ledger（与 decision 1:1 join）
```

**Shadow 与 Active 的区别**：

| 行为 | Shadow（默认） | Active |
|------|---------------|--------|
| dispatch 选 job | FIFO | `pick_best` 打分仲裁 |
| `reject` 决策 | 仅记录，run 照常执行 | 真正拒绝 |
| AIMD cap | 冻结在 max_cap | 真实收紧 dispatch 与 admission |
| 用途 | 校准、采集实际 cache 命中与耗时 | 生效的调度策略 |

Shadow 模式下「拒绝但照常执行」是有意设计：它产出 `decision` 与 `actual` 配对的数据，用来验证策略在真实负载上的表现，再决定是否切到 Active。

### 2.2 线下：离散事件模拟评测

模拟器的作用是**在可复现的负载上公平比较策略**，产出 `sched_eval` 与 `stress_bench` 两组 artifact。

```
generate_rate_limited_workload(seed, n_jobs, overload, ttft, decode)
  → Vec<ScheduledJob>  (arrival_s, priority, session_id, tenant_id,
                         required_rev, cache_ttl_s, prefix_tokens, last_hit)
  → simulate_with_config(jobs, policy, n_workers, ...)
      · workers: Vec<WorkerSlot>  = free_at / session / tenant / rev / reserved_bg
      · 每轮取 free_at 最小的 worker 作为 now_s
      · arrival_s <= now_s 的 job 进入 pending
      · reserved_bg worker 在有 background pending 时只服务 background
      · score_job_v2(...) 给每个 pending 打分，最大者上 worker
      · 更新 lineage_last_hit（sliding TTL renewal）
      · 记录 outcomes → SchedulerPolicyReport
  → 多 seed × regime(normal/overload) × semantics × policy
  → JSON + Markdown artifact
```

**线上与线下的对应关系**（这是理解整个 review 的关键）：

| 线下 simulator | 线上 daemon | 一致性要求 |
|---------------|-------------|-----------|
| `score_job_v2` | `score_with` / `pick_best` | 同一套打分语义：priority base + wait aging + affinity + rescue |
| `inflight_siblings` | `inflight_by_cluster - 1` | 只能用 `now_s` 可见信息 |
| `WorkerSlot` | `SlotState` + semaphore permit | session/tenant/rev 亲和记忆 |
| `pending` + `escalate_due` | `DispatchQueue` + `escalate_due` | defer 到期走同一 forced tier |
| `expiring_hot_hit_rate` / `starved_jobs_over_45s` | `decisions.jsonl` / `actual` / `/metrics` | 同一验收口径 |

模拟器必须**因果**：任何 `arrival_s > now_s` 的 job 都不能影响 `now_s` 的决策，否则 `SessionGuardedDual` 获得线上不可能有的预知能力，评测失真。

## 3. 逐条修复

### Blocker #1 — 在线 aging 被写死的时间戳禁用

- **现象**：`score_with` 内部把 `arrival_s` 写死为 `now`，导致 `wait = now - arrival_s` 恒为 0。
- **影响**：interactive 的 `wait * 2` 与 background 的老化全部失效，`break_affinity_wait_s` 永不触发；线上与线下的 aging 语义不一致。
- **修法**：`score_with` 增加 `arrival_s` 参数。submit 路径传 `meta.submitted_at`，dispatch 路径传 `c.enqueued_at`。
- **测试**：`online_wait_time_aging_changes_dispatch_order` —— 等待 30s 的 interactive 得分 160，等待 1s 得 100，顺序正确；background 老化同样生效。
- **状态**：WSL 验证通过。

### Blocker #2 — 线下评测使用未来信息（非因果 oracle）

- **现象**：`simulate_with_config` 在模拟开始前扫描整个 `jobs` 切片，构造 `session_arrivals`；`expected_reuse` 统计 `(arrival_s, arrival_s + ttl]` 内的同 session 到达数。
- **影响**：`SessionGuardedDual` 在评分时预知未来兄弟到达；线上 daemon 与 4 个 baseline 都没有这个能力，评测不公平、不可信。
- **修法**：删除未来扫描，改为因果 helper `inflight_siblings(job, pending, workers, now_s)`：
  - `pending` 中同 session 且非自身的 job（已到达、待调度）
  - worker 上 `free_at > now_s` 且 session 匹配的 job（仍在运行）
  - 与线上 `inflight_by_cluster - 1` 严格对齐
- **测试**：`test_inflight_siblings_is_causal`（未来兄弟不可见、空闲 worker 的陈旧 session 不计数）、`test_future_arrivals_do_not_change_dispatch_order`（加入 t=100 的未来兄弟不改变 t=0 的调度顺序）。
- **产物**：4 个 artifacts 全部重新生成。验收结论不变（rescue 100%，starvation 0）；数值有真实回落，说明原先的部分「优势」来自预知未来。
- **状态**：WSL 验证通过（15 scheduler tests）。

### Blocker #3 — AIMD cap 从未真正限流

- **现象**（三个子问题）：
  1. `drain_dispatch` 每个 tick 调用 `aimd_tick` 降 cap，但随后无条件把空闲 slot 填满到物理 semaphore 上限；
  2. `evaluate` 中 gate closed 后，非 rescuable 且未超预算/队列的请求穿透到 `admit/normal`；
  3. `estimate_wait = est_service * queued`，既没除以并发数也没算 `deferred`。
- **修法**：
  - 新增纯函数 `aimd_admit_dispatch(active_mode, in_flight, cap, min_cap, max_concurrent)`，Shadow 恒放行、Active 按 clamp 后的 cap 判定；`drain_dispatch` 每轮调用它 gate 真实并发。
  - `evaluate` 的穿透出口先改为 `reject / "aimd_cap"`（修复 blocker）；随后按 P3b §8.4 的真实流量反馈，再改为 `defer / "capacity_wait"`（见下方"容量排队"一节）。准入预算与队列容量仍是硬 429。
  - `estimate_wait(depth, cap) = est_service * (queued + deferred) / effective_concurrency`。
- **测试**：gate 边界（Shadow 恒 true、Active clamp）、admission 在 gate closed 时不再穿透成 admit、wait 随 deferred 增长、随 cap 收紧。
- **状态**：WSL 验证通过（23 unit + 7 e2e）；容量排队改造后的最终端到端结果见第 7 节。

### L1 — bwrap 父线程 10s 回收导致长 run 被杀

- **现象**：全量 Active 中 4 个 fg filler（50s）全部在 10s 左右 `failed/-1`，但 rescue 30/30、starvation=0。
- **根因**：`bwrap --die-with-parent` 用 `PR_SET_PDEATHSIG` 绑定**生成它的线程**；原先通过 Tokio `spawn_blocking` 生成，而 blocking pool 的空闲线程 `KEEP_ALIVE=10s` 会回收该线程，连带 SIGKILL 所有超过 10s 的 sandbox。属于进程生命周期与线程池回收率的耦合，不是 Linux 本身限制。
- **修法**：`supervisor.rs` 用一个专用 OS 线程（`runbay-bwrap-parent`）持有 bwrap 父线程直到 run finalize，由 `SpawnParentGuard` 的 `Drop` 发 `oneshot` 释放。daemon 真崩时所有线程一起退出，`--die-with-parent` 的安全语义不回退。初版手写线程漏掉 Tokio runtime context，出现 `no reactor` 导致 68 run failed / 0 rescue；修正为在线程入口 `Handle::current().enter()` 后 SMOKE `no reactor` 计数归零。
- **验收**：fg filler 50s 正常 succeeded；`grep -c "no reactor"` 为 0。

### L2 — 硬 guardrail 被软 AIMD cap 短路

- **现象**：上一版 `drain_dispatch` 在 `pick_best` **之前**检查 `in_flight >= cap`，一旦 cap 收紧，`ceiling` / `bg_reserved` / `expiry_escalation` 三种硬公平档位永远没有机会触发。starvation=0 是平凡通过（cap 只放行极少数，bg 自然不饿死但吞吐失真）。
- **修法**：新增纯函数 `dispatch_allowed(active_mode, in_flight, cap, min_cap, max_concurrent, reason)`；`reason ∈ {ceiling, bg_reserved, expiry_escalation}` 时无条件放行，其余走 `aimd_admit_dispatch`。cap 检查移到 `pick_best` 之后、仍在同一把锁内（`idx` 不失效）；被否决时用 `release_front()` 把 slot 放回队首，避免 reserved-bg slot 被轮转出位置。
- **测试**：`hard_guardrails_override_soft_aimd_cap`（三个硬 reason 越过 cap、`normal`/`rescue_window` 不越过）、`release_front_keeps_reserved_slot_at_head`。
- **验收**：最终 A/B 中 active 臂 dispatch reason 出现 `bg_reserved: 4`，shadow 臂 0；证明 guardrail 在真实过载下确实触发而非被 cap 屏蔽。

### 容量排队（cap → defer，替代用户可见 429）

- **现象**：修复 blocker #3 后 Active 的 `aimd_cap` 成为真实 429；L3 全量 A/B 中 77/145 次 POST 被拒（53%），其中 30 路并发 warm 提交是触发器，cap 长期停在 `min_cap=2` 使 reject 自我维持。
- **根因**：`note_reject` 把 `aimd_cap` 拒绝计入 10s 拥塞窗口，`reject_rate > 0.10` 让 AIMD 永远无法从 Congested 恢复到 Normal——这是控制器自己的拒绝造成的锁死。
- **修法**：
  - `evaluate` 的 gate-closed 出口返回 `defer / "capacity_wait"`；`defer_until = None`，避免 `expiry_escalation` 在派发层绕过软 cap（buffering 只排队，不改公平仲裁）。
  - 保留 `budget_reject`（默认 fg 120s / bg 600s，请求可覆盖）与 `queue_full` 两个真 429，作为最后硬闸。
  - `run.deferred` SSE 事件带 `reason=capacity_wait`，前端必须展示等待状态，否则"不可感"变成"静默变慢"。
  - AIMD 仍是派发层并发闸门和延迟分母；拥塞信号从 `reject_rate` 转为 `queue_slope` / `starve_rate`。
- **配套**：
  - `beta-bench/scripts/l3_active.sh` 显式传 `deadline_budget_s`（默认 120/600，可用 `L3_DEADLINE_BUDGET_S` 收紧）。
  - `beta-bench/scripts/l3_ab.sh` 把 `rejected(no actual)` 拆成 `reject decisions` / `enforced 429` / `429 rate`，新增 `wait p95`；只报告不判定 429 率（尚无 SLO）。
- **测试**：`aimd_cap_defers_at_admission_and_wait_counts_deferred` 断言 gate closed → `defer/capacity_wait` 且 `defer_until` 为 `None`；原有 `budget_reject_triggers_with_tight_budget` 保证硬闸仍在。

### Blocker #4 — Shadow 下的 reject 丢弃 telemetry 与 actual ledger

- **现象**：`register_submit` 只要看到 `decision == "reject"` 就不再插入 `submits`、并立刻递减 `inflight_by_cluster`。但 Shadow 模式下 supervisor 并不真的拒绝，run 照常执行，于是 `register_run_token` / `on_gateway_call` / `finalize_run` 全部查不到 meta 而静默返回。
- **影响**：`decisions.jsonl` 留下无配对 `actual` 的孤儿行；cache telemetry（cached/prompt tokens、hit）全部丢失；cluster 在途计数被错误提前释放，污染后续 `expected_reuse`。
- **修法**：`register_submit` 增加 `enforced: bool`（= `active_mode`），仅 `enforced && decision == "reject"` 才视为真拒绝。Shadow 下的 reject 只记录决策，attribution 状态完整保留。
- **测试**：`shadow_reject_keeps_attribution_and_writes_actual_row` —— 验证 submits 仍在、inflight 仍为 1、网关调用被计入、actual 行含 `cached_tokens_sum=38000` / `prompt_tokens_sum=40000` / `actual_hit=true`。
- **状态**：WSL 验证通过（24 unit）。

### Blocker #5 — slot 释放不唤醒 dispatch，permit/slot 顺序导致 200ms stall

- **现象**：`SlotGuard::drop` 只归还 slot，不调用 `dispatch_notify.notify_one()`；且 `permit` 先于 `slot_guard` 绑定，退出时 guard 先 drop（slot 看似空闲）而 permit 仍被持有，dispatch 若在此窗口醒来，`try_acquire_owned()` 失败并 return。
- **影响**：排队 run 最长多等一个 200ms tick。
- **修法**：`SlotGuard` 同时持有 `Option<OwnedSemaphorePermit>` 与 `Arc<Notify>`；`Drop` 固定为 **permit 释放 → slot 归还 → notify_one** 三步。`release_permit()` 保留 abort 路径提前释放 permit 的语义；`drain_dispatch` 两处回滚路径顺序也统一。
- **测试**：`slot_guard_drop_releases_permit_slot_and_wakes_dispatch`（三重效果）、`slot_guard_releases_permit_before_returning_slot`（持锁线程验证 permit 严格早于 slot 归还）。
- **状态**：本机 fmt 通过；WSL 编译与测试待执行（预期 26 unit）。

## 4. 改动文件

| 文件 | 涉及 blocker / 修复 |
|------|-------------|
| `crates/runbayd/src/runtime_pool.rs` | #1 #3 #4 + L2 + 容量排队 |
| `crates/runbayd/src/supervisor.rs` | #3 #4 #5 + L1 + L2 + MVCC 竞争 |
| `crates/runbayd/src/dispatcher.rs` | #5 + L2 (`release_front`) |
| `crates/runbay-scheduler/src/lib.rs` | #2 |
| `beta-bench/artifacts/sched_eval.{json,md}` | #2 |
| `beta-bench/artifacts/stress_bench.{json,md}` | #2 |
| `beta-bench/artifacts/beta_bench_results.json` | 保留 main 的 macOS 规范版本（WSL 覆盖已回退） |
| `beta-bench/artifacts/l3_ab_deepseek.json`（新增） | 脱敏线上 A/B 汇总，审计用 |
| `beta-bench/scripts/l3_active.sh` | 容量排队 + MVCC 竞争 + 429/p95 报表 |
| `beta-bench/scripts/l3_ab.sh`（新增） | Shadow-vs-Active 对照组与验收判据 |
| `.gitattributes`（新增） | `*.sh text eol=lf`，修 WSL 下 CRLF 语法错误 |
| `docs/review-fixes.md`（新增） | 本文档 |
| `Cargo.toml` / `Cargo.lock` / `crates/runbay-mvcc/Cargo.toml` | CI：移除未使用的 `thiserror` workspace 依赖 |

## 5. 验证命令

```bash
cd <runbay 仓库根目录>   # WSL 下例如 /mnt/d/<...>/runbay

# 逐 crate
cargo fmt --all -- --check
cargo clippy -p runbay-scheduler --all-targets --locked -- -D warnings
cargo clippy -p runbayd --all-targets --locked -- -D warnings
cargo test -p runbay-scheduler --locked --lib
cargo test -p runbayd --locked

# 全量（交 maintainer 前）
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked

# 线下产物复现
cargo run --release -p runbay-scheduler --bin sched_eval -- \
  --out beta-bench/artifacts/sched_eval.json --md beta-bench/artifacts/sched_eval.md
cargo run --release -p runbay-scheduler --bin stress_bench -- \
  --out beta-bench/artifacts/stress_bench.json --md beta-bench/artifacts/stress_bench.md

# 线上验收（需要 RUNBAY_LLM_API_KEY）
SMOKE=1 ./beta-bench/scripts/l3_active.sh    # 3 候选管线自检
./beta-bench/scripts/l3_active.sh            # 全量单臂
./beta-bench/scripts/l3_ab.sh                # 全量 Shadow vs Active 对照（约 16 min）
L3_DEADLINE_BUDGET_S=8 ./beta-bench/scripts/l3_active.sh  # 紧预算下 budget_reject 硬闸
```

本机 Windows 存在两个与本次改动无关的预先问题：`runbay-sandbox` 使用 Unix-only API（`pre_exec` / `as_raw_fd` / `process_group`），`runbay-mvcc` 在新工具链上报 `unused_mut`。编译验证一律以 WSL 为准。

## 5.5 并发首次提交的 MVCC 初始化竞争

- **现象**：L3 A/B 全量 shadow 臂 30 路并发 warm 提交收到 `HTTP 400 Directory not empty (os error 39)` / `File exists (os error 17)` / `No such file or directory (os error 2)`，随后下游 `json.load` 空输入连锁报错。SMOKE（3 路）碰巧没触发。
- **根因**：`ensure_mvcc_store` 只在缓存查询和插入时加锁，`MVCCWorkspaceStore::new` 在锁外执行；而 `new` 会先 `remove_dir_all(base_dir)` 再重建并 clone 初始快照。30 个并发首次提交互相删除对方正在写入的目录。
- **修法**：把 `MVCCWorkspaceStore::new` 放进 `mvcc_stores` 锁内，用双重检查保证同一 agent 只构造一次（首次本地 IO，一次性的，串行代价可忽略）。
- **配套**：`l3_active.sh` 在 phase A 前加一次 1 s fixture warm-up 提交，提前完成首次初始化，避免其他 first-use 竞争污染被测突发。
- **验收**：全量 A/B 不应再出现 `Directory not empty` / `File exists` / `No such file`；`POST /run` 400 数与 JSONDecodeError 应为 0。

## 7. 最终线上验收（P3b §8.4 + Shadow-vs-Active A/B）

WSL 上以 DeepSeek `deepseek-chat` 为上游，全量 A/B 各臂 30 个 rescue cluster + 4 bg + 4 fg filler，预算 fg 120s / bg 600s。最终报告：

| 指标 | Shadow (FIFO) | Active (policy) | 说明 |
|------|--------------|----------------|------|
| rescue 命中 | 30/30 (100%) | 30/30 (100%) | Wilson95 下界 88.6%；n≥73 才能声明 95% 下界 |
| bg 饿死 (>40s) | 4 | **0** | L1/L2 的真实收益 |
| enforced 429 | 0 | 0 | `aimd_cap` 出口转 `capacity_wait` 后用户可见 429 归零 |
| wait p95 | 101.8s | **22.1s** | 同一根因的另一面：FIFO 让 fg 排在 bg 后面 |
| reject decisions | 0 | 0 | 两臂均无 429 |
| guardrail dispatch | 0 | 4 | `bg_reserved` 在真实过载下触发 |
| orphan admit/defer | 0 | 0 | #4 修复未回归 |

Admission reasons：shadow `normal 26 / capacity_wait 31 / aimd_floor 1 / rescue_window 11`；active `normal 18 / capacity_wait 34 / rescue_window 17`。两臂各 69 次提交、准入行为接近，差异完全在 dispatch：shadow `normal 69`（纯 FIFO），active `normal 35 / rescue_window 30 / bg_reserved 4`。因此 starvation 与 wait p95 的收益来自评分 + 硬 guardrail，而非准入层。

**验收结论**：5 个 blocker + L1/L2 + 容量排队 + MVCC 竞争修复全部通过；A/B verdict PASS。

**未覆盖 / 需注意**：

- 报告为单次运行，只说明关联而非有统计功效的因果效应；429 rate 与 wait p95 目前只报告不判定（尚无 SLO）。
- `capacity_wait` 让 429 对用户隐身，但代价是排队延迟；前端必须展示 `run.deferred` 状态（reason=`capacity_wait`），否则变成"静默变慢"。
- rescue 100% 是点估计，Wilson95 下界 88.6% 未达 95% 声明线。
- 报告未直接观测 `/metrics` 的 `aimd.mode` / `cap` 曲线；`capacity_wait 34` 只能证明闸门在关，cap 是否从地板爬回仍缺直接证据。

复现命令见第 5 节；`L3_DEADLINE_BUDGET_S=8` 可专门验证紧预算下 `budget_reject` 硬闸与 AIMD 的联动。

### 第二轮 review（2026-11-29，见本分支最新提交）

maintainer 在 `d87a890` 后确认 5 个 blocker 全部干净修复（macOS arm64 上 76/76 PASS），并提出 2 个新 blocking：

1. **`beta_bench_results.json` 被 WSL 结果覆盖**：该 artifact 在 `main` 上是 macOS Apple Silicon 的 `apfs_clonefile_syscall` 19×–21× CoW 规范数据，被本分支的 `linux (x86_64) full_copy_fallback` 替换。已 `git checkout main --` 回退，PR 自己的结果仍在 `sched_eval` / `stress_bench`。
2. **`drain_dispatch` 软 cap 否决跳过 reserved slot**：`free_slots = [normal, reserved]` 且 `in_flight >= cap` 时，先弹出的 normal slot 选中普通 FG 被否决，旧代码 `release_front` + `return`，排在后面的 reserved-bg slot 永远没机会触发 `bg_reserved`（硬 guardrail，可绕过软 cap），BG 被饿死。修法：否决时改用 `release` 把 slot 轮转到队尾并 `continue` 尝试下一个 free slot，用 `veto_streak >= free_slot_count()` 限制为一轮完整扫描防止死循环；成功派发时重置计数。同步删掉与 L2 行为矛盾的旧注释（"a fairness reservation is not a cap bypass"），并补充单测 `cap_veto_rotates_to_reserved_bg_slot_instead_of_aborting`（真实 `DispatchQueue` ring `[1,0]` + `pick_best` + `dispatch_allowed`，断言最终在 reserved slot 派发 `bg_reserved`）。

非阻塞项：已把 §5 的本地路径改为仓库相对写法；已新增脱敏 `beta-bench/artifacts/l3_ab_deepseek.json` 供审计。未 rebase 到 `main@95daa02`（reviewer 列为 non-blocking，rebase 会重写 7 个已验证提交并可能与 PR #12 冲突），留待 maintainer 决定。

## 6. 非阻塞建议（review 附带，未处理）

- `daemon_e2e.rs` 只有 Shadow 覆盖；建议补 1–2 个 Active 模式黑盒测试（mode 切换、429 + Retry-After、SSE defer 事件）。
- 补一份脱敏的 DeepSeek L2/L3 reconciliation artifact，使 §8.4 的线上结果可审计。
- `stress_bench.md` 中 `S5_short_ttl_60` 下 `session_guarded_dual` 为 93.59%，低于 95% 线，应显式写明这是 background guardrail 的诚实取舍。
- `--reserved-bg-workers 0` 被 `.max(1)` 挡住；`usize::is_multiple_of` 要求 Rust ≥ 1.87 与 README 的 1.80+ 不符；journal-only 恢复不持久化 tenant/rev/prefix_tokens。
