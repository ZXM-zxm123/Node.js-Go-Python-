# Node.js-Go-Python-
使用 Node.js（Express）提供 REST API 管理任务（增删改查），Go 服务作为核心调度器（基于 cron 和优先级队列），通过 Redis 与 Node.js 通信。Python 作为执行器，订阅任务队列，执行用户提交的 Python/Shell 脚本，返回结果。支持任务依赖（DAG），失败重试，超时控制。Node.js 存储任务日志到 SQLite。输出三端代码及配置文件。
