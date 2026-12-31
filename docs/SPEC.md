# Trackyou v1 技术设计规格说明书（Final Design Spec）

> **定位**：面向科研 Python 项目的轻量级**执行溯源（Provenance）与原地增量复用（In-place Incremental Reuse）库**。
> **核心理念**：纯 Python（`>=3.10`）标准库零依赖、非侵入式接入、保持 `manifest.json` 干净可读（仅记录最新权威状态）。

---

## 1. 目标与非目标（Goals & Non-Goals）

### 1.1 v1 目标
1. **消除重复造轮子**：统一封装科研项目中反复手写的 `manifest.json` 读写、可移植路径、输入/输出文件指纹、参数规范化与比对、步骤依赖联动、崩溃安全 checkpoint、原子落盘与文件锁。
2. **适配不同项目结构**：不强加目录规范或 DAG 调度框架——单脚本、多 Stage 流水线（如 `xmm_tools`）、多目标并行分块 + 状态积累（如 `fermi_dm_lst`）均可低侵入接入。
3. **统一追踪外部命令与核心 Python 函数**：同时支持外部可执行程序（如 `gtselect`、`espfilt`）与纯 Python 科学计算函数（如 `fermipy` 拟合），同时记录**磁盘文件产出（`outputs`）**与 **JSON 结构化计算结果（`result`）**。
4. **原地复用安全闭环**：通过执行前 `running` checkpoint、完整执行身份校验、输入稳定性校验、`clean_before_rerun` 与临时文件原子发布，保证任何崩溃、断电或参数变化绝不导致错误复用。
5. **干净的 `manifest.json`**：只保留最新权威状态，省略空噪音字段，无顶层 `config`/`provenance` 污染，支持跨机器迁移与 Docker 路径挂载。

### 1.2 v1 明确非目标（Non-Goals）
- **不做重型 Pipeline 调度器**：不接管步骤执行顺序或 `--from`/`--to` 编排。
- **不做命令行包装 CLI（无 `trackyou run`）**：所有命令均在 Python 中编排。
- **v1 不做 `@tracker.track` 装饰器**：避免自动猜参黑魔法带来的隐藏风险，v1 聚焦三个直白显式入口（`step` / `run_command` / `run`）。
- **v1 不做多版本缓存池（Content-Addressed Store）**：v1 专注原地复用；未来按需在 Phase 2 扩展。

---

## 2. 核心概念与命名词表（Scientific Naming）

| 名称 | 类型 | 科研含义 |
| :--- | :--- | :--- |
| `Tracker` | 核心类 | 绑定一份 `manifest.json` 的运行追踪器（对应一个分析阶段、天体目标或实验） |
| `Manifest` | 数据类 | `manifest.json` 对应的干净数据结构（只存最新状态，支持下游只读加载与完整性校验） |
| `Step` | 上下文对象 | `with tracker.step(...) as step:` 返回的当前步骤句柄 |
| `StepRecord` | 数据类 | 单个步骤的持久化执行记录（身份、状态、依赖、参数、输入、输出、命令、返回值、耗时、原因） |
| `FileSpec` | 数据类 | 声明某个输入/输出文件及其校验策略，如 `FileSpec(sc_path, check="size_mtime")` |
| `FileRecord` | 数据类 | 已捕获的文件指纹记录（可移植路径、校验模式、`size_bytes`、可选 `mtime_ns` / `sha256`） |
| `CommandRecord` | 数据类 | 一次外部可执行程序调用记录（`program`、`argv`、`shell`、`cwd`、`returncode`、`log_file`、可选 `elapsed_seconds`） |
| `ReuseDecision` | 数据类 | 缓存判定结果（`reusable: bool`、`record: StepRecord | None`、`reason: str`、`diffs: tuple[str, ...]`） |

**核心字段命名约定**：
- `name`：当前 manifest 的逻辑名称（如 `"flare"`、`"init.extract"`、`"01_baseline"`）
- `metadata`：顶层封面背景信息（如 `target_id`、`obs_id`、领域工具版本），**仅作记录、不参与缓存判定**
- `step_id`：步骤在当前 manifest 中的唯一标识（如 `"espfilt:mos1"`、`"chunk:c003"`、`"fit_sed"`）
- `depends_on`：本 manifest 内前置步骤 `step_id` 列表，用于前置校验、`dry_run` 级联与非文件结果联动
- `params`：影响计算结果的科学参数字典（严格校验，参与缓存键）
- `inputs` / `outputs`：单步输入/输出磁盘文件映射 `{逻辑名: Path | str | FileSpec}`
- `result`：单步返回的 JSON 结构化科学结果（如 `{"ts": 42.5, "n_events": 12000}`）
- `products`：整个阶段/任务最终对外发布的交付物路径映射（顶层字段，区别于单步 `outputs`）
- `summary`：整个阶段/任务的顶层汇总指标
- `file_check`：文件校验策略（`"hybrid"` | `"sha256"` | `"size_mtime"` | `"nonempty"`）
- `code_check`：Python 函数源码 AST 指纹策略（`"record"` | `"invalidate"` | `"off"`）
- `clean_before_rerun`：确定要重跑时是否先清理该步骤上次声明的旧输出文件

---

## 3. `manifest.json` Schema 规范（v1）

### 3.1 设计原则
1. **只存最新状态**：重跑后覆盖对应步骤记录，保持文件短小、易读、易 diff。
2. **条件省略空字段**：仅在有值时序列化可选字段（如 `error` 仅失败时出现、`commands` 仅含命令时出现、`callable`/`code_hash` 仅函数步骤出现、`depends_on`/`dep_digests` 仅存在依赖时出现）。
3. **路径可移植**：
   - 所有相对路径统一以 `base_dir = manifest_path.parent` 为基准编码与解码；
   - 若提供了 `workspace`，且目标路径与 `base_dir` 均位于 `workspace` 内，则允许生成跨目录相对 POSIX 路径（如 `"../flare/mos1-allevc.fits"`）；否则退回词法规范化绝对 POSIX 路径；
   - 词法规范化不解引用叶节点 symlink，但兼容操作系统级祖先目录 symlink（如 macOS `/var -> /private/var`）。
   - 用户传入的相对路径输入/输出默认相对于 `base_dir`（在 `run_command` 中未显式指定绝对路径时相对于 `cwd`）。

### 3.2 顶层结构

```json
{
  "schema_version": 1,
  "name": "flare",
  "status": "completed",
  "updated_at": "2026-12-09T07:10:00Z",
  "metadata": {
    "obs_id": "0801230101",
    "xmm_tools_version": "0.4.0"
  },
  "last_run_steps": ["espfilt:mos1", "flag_filter:mos1"],
  "steps": {
    "espfilt:mos1": { "...": "StepRecord" },
    "flag_filter:mos1": { "...": "StepRecord" }
  },
  "products": {
    "clean_events": {
      "mos1": "mos1S001-allevc.fits"
    }
  },
  "summary": {
    "flag_filtered": true
  }
}
```

**状态枚举**：
- **Manifest `status`**：`"running"` | `"completed"` | `"reused"` | `"failed"` | `"dry_run"`
- **Step `status`**：`"running"` | `"completed"` | `"reused"` | `"failed"` | `"dry_run"`

---

## 4. 安全主线、指纹校验与复用语义

### 4.1 崩溃安全状态机（每步强制主线）
当步骤确定需要真实执行（非 `reused` 且非 `dry_run`）：
1. **写前占位**：先将 `step.status = "running"` 与顶层 `status = "running"` 原子写入 `manifest.json`（`running` 永不可复用，彻底消除 `kill -9` / 断电后误复用半截文件的风险）。
2. **可选清理旧产物**：若 `clean_before_rerun=True` 且该 `step_id` 属于重跑（旧 manifest 中已有记录），仅清理该 step 独占的常规文件/符号链接——**严格保护所有步骤（含其他步骤）的输入与输出**，绝不删除目录、未声明文件或首次运行前已存在的用户文件。
3. **输入捕获**：捕获全部 `inputs` 指纹（同一路径不得同时出现在同一步的 `inputs` 和 `outputs`）。
4. **执行主体**：运行外部命令、核心函数或 `with` 块代码。
5. **原子发布临时输出**：若用户使用了 `step.temp_path(final_path)`，主体成功退出后统一 `os.replace` 发布到最终路径。
6. **输出验证与输入稳定性复核**：验证所有声明输出存在且满足空文件约束、捕获输出指纹；同时复核 `inputs` 的 `(size_bytes, mtime_ns)` 在执行期间未被外部篡改。
7. **完成落盘**：写入 `step.status = "completed"` 原子 checkpoint。
8. **失败兜底**：任何异常发生时清理未发布的临时文件，写入 `step.status = "failed"` + `error` + 已记录的 `commands`，原子落盘后原样重新抛出。

### 4.2 文件校验策略（`file_check`）

| 策略 | 捕获字段 | 校验行为 | 适用场景 |
| :--- | :--- | :--- | :--- |
| `"hybrid"`（默认） | `size_bytes` + `mtime_ns` + `sha256` | 先比 `size_bytes` 与 `mtime_ns`，一致则直接命中；若 `mtime_ns` 变化但 `size_bytes` 一致，回退计算 `sha256` 复核 | 绝大多数科研文件（快且抗 `cp`/`rsync`/`touch`） |
| `"sha256"` | `size_bytes` + `sha256` | 每次均校验大小与 `sha256` | 关键小文件、配置文件、严格完整性校验 |
| `"size_mtime"` | `size_bytes` + `mtime_ns` | 仅比对大小与纳秒级修改时间，不读内容 | 数 GB 原始数据（如 Fermi spacecraft FITS） |
| `"nonempty"` | `size_bytes` | 仅验证常规文件存在且 `size_bytes > 0`（`allow_empty=True` 时允许 0 字节） | 外部管理的只读/临时大产物 |

- **策略升级安全**：当当前策略要求 `sha256`（含 `"sha256"` 与 `"hybrid"`）而旧记录缺少 `sha256`（例如从 `size_mtime` 升级）时，直接判定为不匹配并触发重跑，绝不静默降级。
- **`hybrid` 信任边界说明**：若外部程序修改了文件内容又手动恢复了完全相同的 `size_bytes` 和 `mtime_ns`，`hybrid` 不会重算哈希；需要防此类场景时请使用 `"sha256"`。

### 4.3 参数规范化、`result` 安全化与 `float_tol`
- **严格区分 `params`（缓存键）与 `result`（科学输出）**：
  - `params` 中遇到 `NaN` / `±Inf` **直接抛出 `ValueError`**（绝不静默折叠成 `None` 导致不同参数碰撞）；
  - `result` / `metadata` / `summary` 中允许将 `NaN` / `±Inf` 转为 `None` 以输出合法 JSON；
  - `Mapping` 键转为字符串时检测碰撞（如 `{1: "a", "1": "b"}` 抛出 `ValueError`）；
  - 参数比对类型敏感：`True != 1`、`1 != 1.0`；
  - 支持 `Path`（自动转可移植相对路径）、`dataclass`、`Enum`、`set`/`frozenset`（按规范化 JSON 排序）、duck-typed `numpy` 标量/数组、`astropy.units.Quantity`（保留 `{"value": ..., "unit": ...}`）、`SkyCoord`（保留 `frame`、`ra_deg`、`dec_deg`）。为保持 `manifest.json` 简洁可读，容器/Enum/dataclass 采用干净 JSON 值语义，基础类型保持严格类型敏感（`True != 1`、`1 != 1.0`）。
- **浮点容差 `float_tol`**：
  - 仅作为**绝对容差（`abs_tol`，`rel_tol=0.0`）**应用于 `params` 中的有限 `float` 比对（避免对 `7e8` 的 MET 时间戳误施加相对容差）；
  - 支持全局标量（如 `float_tol=1e-6`）或按参数路径指定（如 `float_tol={"tstart_met": 1e-6, "tend_met": 1e-6}`）。

### 4.4 函数代码追踪（`code_check`）
- 仅对 `tracker.run(step_id, fn, ...)` 生效，始终记录 `callable = f"{fn.__module__}:{fn.__qualname__}"`（通过 `inspect.unwrap` 展开包装器）。
- 通过 `inspect.getsource` → `textwrap.dedent` → `ast.parse` → `ast.dump(tree, include_attributes=False)` 计算函数体 AST 的 SHA-256（忽略注释/空行/格式变化）。
- 三种策略：
  - `"record"`（默认）：记录 `code_hash`，不自动失效；若检测到 `code_hash` 变化而复用，打印 warning 并在 `reason` 中注明。
  - `"invalidate"`：将 `code_hash` 纳入缓存键；**fail-closed**——若当前或旧 `code_hash` 为 `None`，视为不可验证并重跑（绝不把 `None == None` 判为未变）。
  - `"off"`：跳过 AST 哈希计算。

### 4.5 复用判定固定顺序（不可绕过的安全边界）
`check_step()` 按以下固定顺序判定，返回 `ReuseDecision(reusable, record, reason, diffs)`：
1. **`depends_on` 前置校验**：检查所有依赖的 `step_id` 在本 manifest 中均存在且状态为 `"completed"` 或 `"reused"`；若为 `"failed"` / `"running"` 或不存在，立即抛出 `DependencyError`。（在 `dry_run` 下，若上游步骤本轮状态为 `"dry_run"`，直接级联返回不可复用：`"dry_run: upstream step '<dep>' would rerun"`。）
2. **`force=True`** → 不复用（`"ran: forced"`）。
3. **旧记录状态**：无旧记录或 `prev.status not in {"completed", "reused"}` → 不复用。
4. **基础执行身份（不可被任何回调绕过）**：比对 `kind`、`program`（命令步骤）、`callable`（函数步骤）、`version`。
5. **`code_check == "invalidate"`**：比对 `code_hash`（fail-closed）。
6. **`depends_on` 内容摘要**：比对 `prev.dep_digests` 与当前上游步骤的确定性摘要（涵盖上游 `outputs` 与 `result`），变化即触发级联重跑。
7. **参数与输入比对**（或显式 `match_override`）：
   - 默认逐项比对 `params`（含 `float_tol`）和 `inputs`（键集合 + 路径 + 磁盘指纹）；
   - 若提供了 `match_override(prev_record, current_spec) -> tuple[bool, str] | None`：返回 `(True, msg)` 时可跳过默认 `params`/`inputs` 差异（但**仍强制执行第 8 步输出校验**）；返回 `(False, msg)` 时直接判重跑；返回 `None` 时回退默认比对。
8. **输出完整性校验（不可绕过）**：若本次预先声明了 `outputs`，核对键与路径一致；校验旧记录中所有已记录输出文件均满足磁盘指纹；若 `require_outputs=True` 且旧记录既无 `outputs` 也无 `result`，判重跑。
9. **附加否决回调 `reuse_if(prev_record) -> bool | tuple[bool, str]`**：仅在前面全部通过后执行，只能收紧（否决）复用，不可放宽。
10. **全部通过** → 复用，保留原始 `started_at`、`finished_at`、`elapsed_seconds`、`commands`、`outputs`、`result`，状态设为 `"reused"`。

---

## 5. 公开 Python API 设计

### 5.1 `Tracker`
```python
from trackyou import Tracker, FileSpec

with Tracker(
    manifest_path=stage_dir / "manifest.json",
    name="flare",
    workspace=workdir,
    metadata={"obs_id": "0801230101"},
    file_check="hybrid",
    code_check="record",
    float_tol=None,
    clean_before_rerun=False,
    lock=True,        # 进入上下文时先拿锁，再读旧 manifest
    dry_run=False,
    force=False,
) as tracker:
    ...
    manifest = tracker.finish(
        products={"clean_events": clean_events},
        summary={"flag_filtered": True},
        prune_unseen_steps=False,
    )
```
- `with Tracker(...)` 正常退出若用户未显式调用 `finish()`，自动收尾写入最终状态（存在任何 `failed`/`running` 步骤时绝不标为 `completed`；零步骤执行时记为 `completed` 而非 `reused`）。
- 退出时有未捕获异常，自动持久化 `status="failed"` 与 `error`，并释放锁。

### 5.2 入口一：通用上下文管理器 `tracker.step(...)`
```python
with tracker.step(
    "espfilt:mos1",
    params=esp_params,
    inputs={"raw_event": evt_path, "ccf": FileSpec(ccf_path, check="size_mtime")},
    outputs={"allevc": allevc_path, "gti": gti_path},  # 推荐预声明；也可块内 set_outputs
    depends_on=None,
    version="1",
    clean_before_rerun=True,
) as step:
    if step.should_run:  # dry_run=True 时永远为 False！计划态看 step.would_run
        tmp_out = step.temp_path(allevc_path)  # 可选：写临时文件，成功退出自动 os.replace 发布
        try:
            res = sas_runner.run(cmd)
            step.record_command(
                program="espfilt",
                argv=cmd.argv(),
                shell=res.shell,
                cwd=cmd.cwd_path,
                returncode=res.returncode,
                log_file=res.log_path,
                elapsed_seconds=res.elapsed_seconds,
            )
        except SASCommandError as exc:
            if exc.result is not None:
                step.record_command(program="espfilt", returncode=exc.result.returncode, log_file=exc.result.log_path)
            raise
        step.set_result({"good_time_sec": 34210.5})
```

### 5.3 入口二：外部命令 `tracker.run_command(...)`
```python
rec = tracker.run_command(
    "gtselect",
    argv=["gtselect", f"infile=@{photon_list}", f"outfile={ev_sel}", "emin=100", "emax=300000"],
    params={"emin": 100, "emax": 300000, "rad": 15.0},  # 可选；不传时以规范化 argv 作为参数键
    inputs={"photon_list": photon_list},
    outputs={"ev_sel": ev_sel},
    depends_on=None,
    cwd=target_dir,
    env=None,
    log_file=logs_dir / "gtselect.log",
    timeout=None,
    version="1",
)
```
- **契约明确**：`program = argv[0]` 永远属于执行身份；显式传 `params` 时，以 `params` 为参数缓存键（避免 `chatter` 或临时路径扰动缓存），`argv` 完整记录于 `commands` 用于溯源；不传 `params` 时以 `argv` 为参数缓存键。

### 5.4 入口三：核心 Python 函数 `tracker.run(...)`
```python
rec = tracker.run(
    "fit_sed",
    fit_sed_model,
    call_args=(ev_path, ltcube_path, sed_path),
    call_kwargs={"model": "LogParabola", "bins_per_decade": 4},
    params={"model": "LogParabola", "bins_per_decade": 4},
    inputs={"evfile": ev_path, "ltcube": ltcube_path},
    outputs={"sed_fits": sed_path},
    depends_on=["01_baseline"],
    version="1",
    code_check="record",
)
sed_summary = rec.result
```
- `call_args` / `call_kwargs` 专门用于调用函数，`params` / `inputs` / `outputs` 专门用于追踪声明，彻底杜绝参数自动绑定错位。

### 5.5 并行 Fan-out：`check_step` + `start_step` + `run_isolated_step` + `record_step`
- 主进程调用 `tracker.check_step(...)` 判断复用并提前预留 `step_id` 与输出路径，命中则 `tracker.reuse_step(decision)`；
- 提交 worker 前，主进程调用 `tracker.start_step(step_id)` 落盘 `running` checkpoint 并在全局所有权保护下执行可选 `clean_before_rerun`；
- Worker 进程调用 `run_isolated_step(...)` 执行计算（不碰 `manifest.json` 也不自行清理旧文件），**内部捕获普通异常并返回可 pickle 的 `failed` `StepRecord`**；
- 主进程收集 `future.result()`，调用 `tracker.record_step(record)`（完整核对 `kind`/`program`/`callable`/`code_hash`/`version`/`params`/`inputs`/`outputs` 并校验输出冲突后再消费预留并原子落盘）；
- 若发生 `BrokenProcessPool` 或 worker 意外崩溃，主进程调用 `tracker.record_step_failure(step_id, error)`（或在退出 `with Tracker` 时由 `__exit__` 自动把未完成 `running` 步骤标为 `failed`）。

### 5.6 下游只读加载与校验：`Manifest`
```python
from trackyou import Manifest

flare = Manifest.load(flare_dir / "manifest.json", workspace=workdir, require_ready=True)
mos1_evt = flare.resolve_path(flare.products["clean_events"]["mos1"])
issues = flare.verify_outputs()  # 返回缺失或损坏的输出说明列表，空列表表示完好
```

---

## 6. 并发安全、原子性与容错细节

1. **原子落盘**：同目录唯一随机临时文件（`tempfile.mkstemp`）→ `flush()` → `os.fsync()` → `os.replace()`（尽最大努力 fsync 父目录），异常时清理临时文件。
2. **文件锁（`exclusive_lock`）**：POSIX `fcntl.flock(LOCK_EX | LOCK_NB)`，锁文件默认 `.<manifest_name>.lock`；在 `with Tracker(..., lock=True):` 进入时**先获取锁再读取旧 `manifest.json`**；冲突立刻抛 `LockContentionError`。
3. **`dry_run` 零副作用**：不建目录、不建锁、不写磁盘、`step.should_run` 恒为 `False`、上游未生成文件不报错且能通过 `depends_on` 准确级联。
4. **损坏与错配保护**：
   - `schema_version` 不兼容 → `SchemaVersionError`
   - `name` 不一致 → `ManifestMismatchError`
   - JSON 损坏 → `ManifestCorruptError`（`force=True` 时允许重建）
   - 同轮重复 `step_id` 或不同步骤声明同一输出路径 → `ValueError`

---

## 7. 源码与文档结构

```text
Trackyou/
├── pyproject.toml
├── README.md
├── .gitignore
├── docs/
│   ├── SPEC.md
│   ├── Makefile
│   └── source/
│       ├── conf.py
│       ├── index.rst
│       ├── quickstart.rst
│       ├── concepts.rst
│       ├── recipes.rst
│       └── api.rst
├── src/trackyou/
│   ├── __init__.py
│   ├── py.typed
│   ├── errors.py
│   ├── paths.py
│   ├── sanitize.py
│   ├── fingerprint.py
│   ├── codehash.py
│   ├── io.py
│   ├── models.py
│   ├── matching.py
│   ├── runner.py
│   └── tracker.py
└── tests/
    ├── test_paths_and_io.py
    ├── test_sanitize_and_diff.py
    ├── test_fingerprint.py
    ├── test_codehash.py
    ├── test_tracker_step.py
    ├── test_tracker_command.py
    ├── test_tracker_function.py
    ├── test_dependencies.py
    ├── test_parallel_fanout.py
    └── test_scenarios_realworld.py
```
