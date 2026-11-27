# data-qd-238 · 本地服务进程监督

管理端通过 `Supervisor.target(argv)` 设置一项需要持续运行的服务，由调用者
显式传入单调整数 tick 执行 `reconcile(now)`。存活时不重复启动；任何非计划退出
（包括退出码 0）从观察到的 tick 开始累进退避。切换规格先停止并回收旧子进程，
再启动新规格；设置 `None` 后对现在和未来都不再重启。用上下文管理器回收进程。

Python 3.9+，标准库。单线程管理端，仅拥有直接子进程，不处理进程组、就绪探针、
持久化或后台定时器。argv 是可信本地命令，不经 shell；默认模式的 `Popen`
错误向调用者报告。使用相同规格不重置退避。

## 滚动换版

使用 `Supervisor(rolling=True, ready_timeout=3, drain_timeout=6, ...)`
开启可选的滚动模式。每次启动的实例都有监督器内不复用的整数 `generation`
和独占的 Unix socket 路径；路径通过 `SUPERVISOR_ENDPOINT` 传给子进程。

`reconcile(now)` 返回的状态通过 `active`、`warming`、`draining` 暴露三个
只读角色，缺席为 `None`，并提供 `next_start` 与 `last_failure`。外部应用
检查通过后调用 `mark_ready(generation)`；确认不会当场切流，只会在下一次
`reconcile` 时生效。

请求分发方用 `acquire()` 获取绑定现役实例的 `Lease`，请求结束后调用
`release(lease)`。退场实例会保留到租约结束、自行退出或达到 `drain_timeout`。
监督器最多保留两个直接子进程和 1,024 个有效租约；进程时限完全由显式 tick
控制，没有后台线程。

```sh
python3 -m unittest -v
python3 demo.py
```

自制演示启动真实 Python 子进程，每次写一行并以 7 退出；
预期 `exit=7; restart allowed at tick=2; child runs=2`，tick 1 不启动新进程。

## 上游/下游固定配对

`DependencySupervisor(source_argv, worker_argv, *, ready_timeout=3, delay=2,
max_delay=8)` 只管一对固定服务，不改动上面两种 `Supervisor` 模式的契约。

```python
with DependencySupervisor(source, worker) as sup:
    view = sup.reconcile(0)                 # source 正在候选
    sup.mark_source_ready(view.source.warming.generation)
    view = sup.reconcile(0)                 # source 成为现役，worker 启动
    binding = view.pending_binding           # source/worker 的 InstanceInfo
    # 可信适配器据此配置下游并验证请求确实到达该上游：
    #   ... write binding.source.endpoint into worker config ...
    assert sup.confirm_binding(binding)     # 只记账
    view = sup.reconcile(0)                 # 同一对存活进程 → worker_serving
    lease = sup.acquire("worker")
    ... request via lease.endpoint ...
    sup.release(lease)
```

要点：

- `reconcile(now)` 返回 `DependencyStatus`：`source` 是常规滚动 `Status`，
  `worker` 是当前下游 `InstanceInfo`（或 `None`，存在也不代表可接单代），
  `pending_binding` 至多一份，`worker_serving` 表示本次调和后下游可派发。
- 没有存活现役上游时绝不启动下游；上游自身的 `acquire("source")` 与下游
  各有 1,024 份名额，互不占用。
- 上游丢失时旧绑定立即失去派发资格。下游若已服务过，可保留原进程（维持
  进程内状态）等待新上游，也可在调和时回收后另起；未绑定成功过的下游在
  上游丢失时直接回收。无论哪条路线，都必须对新上游取得一份新绑定并重新
  确认才能接单。已派出请求不跨故障补发。
- 下游自行退出只影响下游的重试，不改变上游的服务或退避；新下游需要新的
  确认，旧确认不可复用。`close()` 幂等，回收双方、取消重试并使所有绑定失效；
  关闭后 `reconcile` 抛 `RuntimeError`。

测试见 `test_dependency_supervisor.py`：真实 `source`/`worker` 子进程经
Unix socket 查询，进程状态全部用显式 tick 与 `Popen` 句柄核对。

## 服务退避期内的诊断额度借用

`HostSupervisor(service_argv, *, total_slots, service_slots, delay=2,
max_delay=8)` 在保留上面两种监督器契约的同时，管理一个持续服务和一批一次性
诊断作业。`total_slots`（2–16）是准入额度，服务固定占 `service_slots`，
其余 `total_slots - service_slots` 是诊断的常规额度；所有未回收的直接子进程
都按启动时的成本计入，实际启动前不得超额。

- `submit(argv, *, slots, max_ticks, interruptible=False)` 只入队并返回
  监督器内不复用的作业 ID；时限从**实际启动**的 tick 算起，排队不消耗时限。
  排队、在跑、未取走结果合计超过 64 项时抛 `OverflowError`。
- 服务的任何非计划退出（含退出码 0）与启动失败都从观察到的 tick 起退避，
  间隔按 `delay` 翻倍至 `max_delay`，成功拉起不重置。到点当次调和即重启，
  优先于派发新作业，无需额外重试指令。
- 派发时作业只与其他作业竞争常规额度；超出常规额度即视为借用，只允许发生在
  服务退避期且机器仍有空闲额度时。不可中断的借用者必须满足
  `now + max_ticks <= 服务重启 tick`；可中断借用者无此限制。不满足准入规则的
  作业留在队列，队首不合格不会挡住后面合格的作业。
- 当次调和先结算在跑作业：观察到自然退出记 `"exited"`（优先），达到自身时限
  （含等于）记 `"timeout"`。服务要启动而额度不足时，只回收在跑、借用了预留
  额度且允许中断的作业，从最近派发的开始逐个回收、够用即停，记 `"reclaimed"`；
  回收发生在新服务进程启动之前。作业启动失败记 `"start_error"`，不占额度、
  不阻塞其他作业。
- `reconcile(now)` 返回只读视图：`service_pid`、`service_next_start`
  （非退避为 `None`）、`service_last_failure`、`queued` 与只读 `running`
  （每项含 `job_id`、`pid`、`slots`、`deadline`）。`take_result(job_id)`
  一次性取走 `JobResult(outcome, returncode)`，未知 ID、无结果或已取走返回
  `None`；不自动重跑。支持上下文管理和幂等 `close()`，关闭后提交/调和抛
  `RuntimeError`。

```python
with HostSupervisor(service, total_slots=5, service_slots=2,
                    delay=4, max_delay=8) as sup:
    sup.reconcile(0)                     # 服务立即拉起
    job = sup.submit(diag, slots=2, max_ticks=4)
    view = sup.reconcile(10)            # 退避空档内按准入规则借用
    ...
    print(sup.take_result(job))         # JobResult(outcome='timeout', ...)
```

测试见 `test_host_supervisor.py`，全部使用真实子进程与显式 tick，退出观测通过
同 tick 轮询 `reconcile` 或 `/proc` 僵尸状态同步，不使用固定睡眠猜测状态；
`demo_host.py` 是可直接运行的简短用法。

## 诊断标准流证据的有限采集

`HostSupervisor(..., report_budget=None)` 可选开启证据预算：`report_budget`
为 `None` 或 1 至 1,048,576 之间的整数字节数。`submit(..., report_limit=None,
report_discardable=False)` 中指定 `report_limit`（1 至预算之间的整数）即表示
采集该作业的 stdout 与 stderr；整数参数不接受布尔值，`report_discardable`
必须为布尔值且只允许用于采集作业，非法参数抛 `ValueError` 且不改变队列或
作业 ID。未请求采集的作业保持原有标准流行为与原样的两字段 `JobResult`；
常驻服务本身从不采集。仍共用 64 项记录上限。

- 采集作业的 `take_result` 仍只交付一次，在 `outcome`、`returncode` 之外
  另有 `report_state`、`stdout`、`stderr`。两条流按各自写入顺序返回原始
  `bytes`（不解码、不保证跨流顺序）。`"complete"` 时给出两个流的完整字节，
  空流为 `b""`；`"overflow"`（总量超上限，不交出截断前缀）、`"capture_error"`
  （采集 I/O 失败）、`"not_started"`（进程本身未能启动）、`"evicted"`
  （证据被允许丢弃）四种状态下两个流均为 `None`。无终态、ID 未知或结果已
  取走仍返回 `None`。
- 两条流在每次 `reconcile` 开头都做非阻塞排空，即使调用方暂不 `take_result`、
  即使已经超限，也不会因管道写满卡住诊断，更不会因此杀进程或改写退出码与
  结束原因。子进程退出后先把两条流结清到 EOF 才发布结果，绝不把退出但未
  采完的内容提前当作完整证据。仅允许操作系统管道与固定大小读块的临时空间，
  不转存文件、不做无界缓冲。
- 额度记账：在跑的采集作业从启动到回收并结清两条流，按整个 `report_limit`
  预留；终态且证据完整、尚未取走的作业只占实际字节数；其他终态不占。
  预留与已保留的完整证据之和不得超过预算，预留内的字节不重复计费。取走
  结果即释放占用，但不会当场启动另一个作业。
- 进程准入已通过、仅证据额度不足时，可整份丢弃**明确允许丢弃**的、已结清的
  完整证据后再派发；本来就有足够空间时不得丢弃，可放弃字节不足以腾位时也
  不丢弃，运行中的作业与必须保留的证据绝不动。被证据额度挡住的作业不会
  阻塞后面同时满足两种额度的作业，当次调和持续派发到没有可直接启动者。
  服务到期仍按原规则当次调和重启，进程上限、退避、借用与回收资格不变。
- `close()` 实际回收所有直接子进程，并释放全部采集管道与未取走数据；
  关闭不悬挂、不泄漏预留或子进程。

```python
with HostSupervisor(service, total_slots=5, service_slots=2,
                    report_budget=256) as sup:
    sup.reconcile(0)
    job = sup.submit(diag, slots=1, max_ticks=10, report_limit=128)
    ...
    result = sup.take_result(job)
    # result.report_state == "complete"; result.stdout/result.stderr 是 bytes
```

测试见 `test_host_reports.py`，使用真实子进程、以子进程自己写出的标记文件
或同 tick 轮询 `reconcile` 作为同步条件（包括远超管道容量的双流写入），不靠
固定睡眠猜测进程状态；`demo_host_reports.py` 是可直接运行的简短用法。

