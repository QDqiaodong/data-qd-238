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
