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


## 成组诊断的统一放行

`HostSupervisor` 支持把多个探针作为一批诊断提交，让它们先各自就位，再在同一
时刻开始采样。`submit_batch(members, *, prepare_timeout, retry_delay,
max_ticks)` 只入队，返回一个与普通作业共用、监督器内不复用的正整数批 ID。
`members` 是按结果顺序排列的 2–8 个 `(argv, slots)`；argv 与整数校验口径
同 `submit`，`prepare_timeout`、`retry_delay`、`max_ticks` 均为 1–10,000
的 tick。整批 slots 超出常规诊断额度即抛 `ValueError`；非法提交不消耗 ID。
批从入队到结果被取走一直按成员个数计入原有的 64 项记录上限，超出时整批拒绝
并抛 `OverflowError`。成员没有可单独领取的 ID。

### 子进程协议

成员是配合此协议的可信直接子进程，argv 原样启动，不经 shell。每次启动通过
环境变量给成员：

- `SUPERVISOR_BATCH_READY`：本次启动专用、初始不存在的绝对路径。成员完成
  准备后创建该空文件。
- `SUPERVISOR_BATCH_GO`：同一批所有成员、所有准备重试共用的路径，不与其他批
  共用。成员等待该文件出现后才开始真正诊断。

监督器只在**同一次调和**确认所有成员都已就位且都未观察到退出时，才创建这一份
GO 信号；不存在逐个成员先后放行的状态。后一个路径在每个成员每次启动时都是
新的，旧进程的就位信号不能给替代进程使用。控制文件由监督器管理，批结清或关闭
时清理，不用于传递诊断数据。

### 状态、结果与准入

- `batch_status(batch_id)` 返回只读视图，含 `phase`（`queued`、`preparing`、
  `retry_wait`、`running`、`done`）、按成员顺序的 `pids`（当前没有未回收
  进程的位置为 `None`）、仅重试等待期有值的 `retry_at`，以及最近一次准备失败的
  `failure`。未知或已领取返回 `None`。
- `take_batch_result(batch_id)` 一次性取走结果：整批在放行后全部结清为
  `outcome="finished"`，`members` 是按提交顺序的普通两字段 `JobResult`
  元组；两轮准备都失败为 `outcome="prepare_failed", members=None`（失败原因
  在领取前仍可从批状态读到）。非终态、未知或已取走返回 `None`。普通
  `take_result` 不领取批，批也不请求标准流证据。
- 批只使用常规诊断额度，不能借用服务预留；只有所有缺失成员（第一轮后保活的
  成员已占住自己的额度）在常规额度中都放得下，才整轮开始准备，绝不先占一半再
  等别人腾位。计入已启动且未回收的所有诊断进程，包括准备中、等待重试、已放行
  的成员与普通借用者，真实回收前都不算空位。普通作业原有借用与证据规则不变，
  但同样把这些批成员计入进程占用。服务到期仍优先重启；批不参与借用，也不会因
  服务重启被抢占。
- 同一时间最多一批处于准备或等待重试；已放行的批不受此限。普通作业与能开始
  准备的批按提交顺序竞争空位，不能开始准备的批不挡后面的普通作业，同一次调和
  继续处理仍能启动的工作；重试未到 tick 或整轮额度不足时不尝试启动。

### 失败、重试与时限

每轮准备时限从实际开始该轮的 tick 起算；到期限 tick 才首次确认齐备已太迟。
任一成员无法启动、放行前被观察到退出、或到期仍未放行，整轮失败，分别记
`start_error`、`early_exit`、`ready_timeout`（同次既观察到退出又到期时优先记
退出）。控制文件的建立或发布 I/O 失败记 `prepare_io_error`，同样不得放行。
第一轮失败后，下一轮最早在观察失败的 tick 加 `retry_delay` 时开始；此时可以
保留仍活着、已在本轮期限前被调和确认就位且未放行的成员（默认如此，子类设
`KEEP_READY_ON_FAILURE = False` 则全部回收），其余成员必须在这次调和回收；
`ready_timeout` 失败一律全部回收。
保活成员在等待期继续真实占位，自行退出则回收并在下轮重新准备，不额外消耗重试
次数。第二轮失败必须实际回收剩余成员并结清，不做第三轮。

真正放行才开始计算所有成员的 `max_ticks`；排队、准备与退避都不计入运行时间。
此后各成员独立按普通作业的退出与超时规则结算（同次自然退出优先），一个成员
退出不会触发新一轮准备或杀掉其他成员。关闭时回收所有准备中、等待重试或已放行
的直接子进程，取消等待并清理控制文件与批记录。

```python
with HostSupervisor(service, total_slots=5, service_slots=2) as sup:
    sup.reconcile(0)
    batch = sup.submit_batch(
        ((producer_argv, 1), (consumer_argv, 1)),
        prepare_timeout=5,
        retry_delay=2,
        max_ticks=4,
    )
    sup.reconcile(1)
    sup.batch_status(batch)          # 观察 preparing / retry_wait / running
    ...
    result = sup.take_batch_result(batch)
    # result.outcome == "finished"；result.members 按提交顺序
```

测试见 `test_host_batches.py`，全部使用真实子进程、显式 tick 与成员自己产生的
标记文件同步（含 `/proc` 僵尸核对），不靠固定睡眠猜测进程状态；
`demo_host_batch.py` 是可直接运行的简短用法。

## 停服维修：让控制器与离线维修程序共用同一份约定

`Supervisor(maintenance_root=root)` 在普通模式下开启可选的停服维修协调。
`root` 必须是调用方传入的、已存在的绝对目录；它在整个维修期间不被重命名、
删除或替换，只有其下的业务数据（如 `root/data`）可以在窗口内整体替换。同一
服务的所有参与方必须使用同一规范化路径。`maintenance_root` 不能与
`rolling=True` 同时使用（抛 `ValueError`）。未开启该选项时，普通模式、滚动
模式、依赖监督和主机诊断的行为完全不变。

协调状态只放在 `root` 下的几个文件中，全部使用内核 `flock`：

- `gate`：仅在登记、进入窗口、退出结清等短临界区持有。
- `service`：表示“某项服务有运行资格”，由控制器启动的本地辅助进程持有，
  并**被真实负载继承**。只要负载还活着，这个锁就在；控制器被强杀也不释放。
- `window`：由当前唯一一个离线维修窗口持有。
- `request`：原子写入的一份未完成请求与票号，只在窗口标记完成并正常退出后
  才删除。

因此，控制器被杀后服务仍在访问数据时，维修窗口进不来，新控制器也不会再派生
第二个负载；旧负载真正退出（内核释放继承的锁）后，无需删锁文件、无需等租期、
无需重启机器即可继续。

### 值班程序接口

```python
from supervisor import request_maintenance, maintenance_window

ticket = request_maintenance(root)      # 登记一轮维修，返回非空票号
# ... 等待当前控制器在下一次 reconcile 停止并回收自己的负载 ...
with maintenance_window(root, ticket) as window:
    # 这里可以整体替换 root/data 等业务数据
    window.complete()                   # 标记完成；仍要正常退出窗口才结清
```

- 登记不等待服务退出，也不杀任何进程；未完成时重复登记返回原票号，一轮结束
  后再登记得到新票号。控制器关闭、被强杀或新建实例都不撤销请求。
- `maintenance_window` 对未知、过期或非当前票号抛 `ValueError`；票号匹配但
  仍有服务持有运行资格、或已有另一个窗口在用时，进入即抛 `BlockingIOError`，
  不排队、不消费票号。只有成功进入者可以改数据。
- 只有 `window.complete()` 之后正常退出窗口才结束请求；未标记、抛异常或维修
  进程被强杀都只放弃本次窗口，请求与票号保留，接手人可用同一票号再次进入并
  明确结束。窗口对象只对本次持有有效，退出后调用 `complete()` 抛
  `RuntimeError`。

### 控制器侧状态

启用该选项后，`reconcile(now)` 的约定：

- 有未完成请求时，本实例停止并回收**自己**管理的负载，返回
  `Status.phase == "maintenance"`，`pid` 与 `next_start` 均为 `None`。它不会
  杀、接管或伪称拥有其他实例的负载；没有自己的负载时直接保持挂起。
- 没有维修请求、但其他进程的负载仍持有运行资格时，非空目标返回
  `"occupied"`，同样 `pid`、`next_start` 为 `None`，不会启动第二份。
- 维修中的计划停机不计作意外退出，也不继承此前的退避；请求正常结束后，非空
  目标在下一次有运行资格的调和里立即启动。空目标仍停止自己的负载并返回
  `"stopped"`，不影响维修请求。
- 没有维修请求时的真实退出码、退避、等待与启动失败口径与普通模式一致；启动
  失败（如无效 argv）向调用者抛出 `OSError`，且不残留运行资格。

`close()` 正常关闭时会结清自己管理的负载与辅助进程，但不会关闭别人持有的
维修窗口。

自动化测试见 `test_maintenance.py`，全部用真实负载进程与可观测的写入/退出
握手配合有界等待；`demo_maintenance.py` 是可直接运行的简短用法。
