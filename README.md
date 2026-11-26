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

