# data-qd-238 · 本地服务进程监督

管理端通过 `Supervisor.target(argv)` 设置一项需要持续运行的服务，由调用者
显式传入单调整数 tick 执行 `reconcile(now)`。存活时不重复启动；任何非计划退出
（包括退出码 0）从观察到的 tick 开始累进退避。切换规格先停止并回收旧子进程，
再启动新规格；设置 `None` 后对现在和未来都不再重启。用上下文管理器回收进程。

Python 3.9+，标准库。单线程管理端，仅拥有直接子进程，不处理进程组、就绪探针、
持久化、启动失败重试或后台定时器。argv 是可信本地命令，不经 shell；
`Popen` 错误向调用者报告。使用相同规格不重置退避。

```sh
python3 -m unittest -v
python3 demo.py
```

自制演示启动真实 Python 子进程，每次写一行并以 7 退出；
预期 `exit=7; restart allowed at tick=2; child runs=2`，tick 1 不启动新进程。
