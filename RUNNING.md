# 本地运行

当前项目为 Python 3.11 纯标准库工程（零第三方依赖），当前执行环境不提供 Docker，无需创建 `.venv`，也不要运行 `pip` / `uv install` 或 `docker compose`。

直接运行测试（0 秒启动）：

```sh
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

若当前环境已预装 `pytest`，也可直接运行：

```sh
PYTHONPATH=src python3 -m pytest -q
```

请优先使用仓库自带的 CLI 子命令（如 `demo`/`run`、`bench`、`fuzz`/`fault-replay`、`resume-demo`）进行终端探测、压测与对抗验证；启动服务时直接沿用 README 里的本地命令，去掉 `docker compose exec -T app`。

`resume-demo` 会在临时 SQLite 文件上模拟“前半分片入账 → 关闭进程（停电）→ 新进程重开同一 WAL 库 → 乱序补齐剩余分片 → 整窑最终化”，并逐项断言重启续跑后的入账权重/摘要与一次性整窑参考一致、空匣钵与超期读数不改变回执、混车/分车取舍理由已写入账本。
