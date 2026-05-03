# 分布式任务调度系统

一个基于 Node.js、Go 和 Python 的分布式任务调度系统，支持任务的创建、调度和执行。

## 架构

- **Node.js API**: 提供 REST API 接口管理任务，使用 SQLite 存储数据
- **Go 调度器**: 核心调度器，基于 cron 和优先级队列，使用 Redis 与其他服务通信
- **Python 执行器**: 订阅任务队列，执行用户提交的 Python/Shell 脚本

## 功能特性

- 任务增删改查 (CRUD)
- 定时任务 (Cron)
- 优先级队列
- 任务依赖 (DAG)
- 失败重试
- 超时控制
- 任务日志

## 快速开始

### 使用 Docker Compose (推荐)

```bash
# 启动所有服务
docker-compose up -d --build

# 查看日志
docker-compose logs -f

# 停止服务
docker-compose down
```

### 手动启动

#### 1. 启动 Redis

```bash
# 使用 Docker
docker run -d -p 6379:6379 redis:7-alpine
```

#### 2. 启动 Node.js API

```bash
cd nodejs-api
npm install
npm start
```

#### 3. 启动 Go 调度器

```bash
cd go-scheduler
go mod download
go run main.go
```

#### 4. 启动 Python 执行器

```bash
cd python-executor
pip install -r requirements.txt
python executor.py
```

## API 文档

### 创建任务

```bash
POST /api/tasks
Content-Type: application/json

{
  "name": "My Task",
  "type": "python",
  "script": "print('Hello, World!')",
  "cron": "0 * * * *",
  "dependencies": [],
  "priority": 5,
  "maxRetries": 3,
  "timeout": 300
}
```

### 获取所有任务

```bash
GET /api/tasks
```

### 获取单个任务

```bash
GET /api/tasks/{id}
```

### 更新任务

```bash
PUT /api/tasks/{id}
Content-Type: application/json

{
  "name": "Updated Task"
}
```

### 删除任务

```bash
DELETE /api/tasks/{id}
```

### 获取任务日志

```bash
GET /api/tasks/{id}/logs
```

## 示例

### 执行 Python 脚本

```bash
curl -X POST http://localhost:3000/api/tasks \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Python Example",
    "type": "python",
    "script": "import time\nfor i in range(5):\n    print(i)\n    time.sleep(1)",
    "priority": 10,
    "timeout": 10
  }'
```

### 执行 Shell 脚本

```bash
curl -X POST http://localhost:3000/api/tasks \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Shell Example",
    "type": "shell",
    "script": "echo \"Hello from Shell\"; ls -la",
    "priority": 5
  }'
```

### 任务依赖

```bash
# 创建任务 A
curl -X POST http://localhost:3000/api/tasks \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Task A",
    "type": "python",
    "script": "print(\"Task A\")"
  }'

# 创建任务 B，依赖任务 A
curl -X POST http://localhost:3000/api/tasks \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Task B",
    "type": "python",
    "script": "print(\"Task B\")",
    "dependencies": ["task-a-id"]
  }'
```

### 定时任务

```bash
curl -X POST http://localhost:3000/api/tasks \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Hourly Task",
    "type": "python",
    "script": "print(\"Running hourly task\")",
    "cron": "0 * * * *"
  }'
```

## 项目结构

```
.
├── nodejs-api/          # Node.js API 服务
│   ├── server.js        # API 主程序
│   ├── database.js      # 数据库操作
│   ├── alert-sender.js  # 告警发送器
│   ├── package.json
│   └── Dockerfile
├── go-scheduler/        # Go 调度器服务
│   ├── main.go
│   ├── go.mod
│   └── Dockerfile
├── python-executor/     # Python 执行器服务
│   ├── executor.py
│   ├── requirements.txt
│   └── Dockerfile
├── docker-compose.yml   # Docker Compose 配置
└── README.md
```

## 告警机制

### 功能说明

系统支持任务失败时的告警功能，具有以下特性：

- **自动检测失败任务**：当任务执行状态变为 `failed` 时自动触发告警
- **去重机制**：同一任务 ID 在 10 分钟内只发送一次告警
- **异步发送**：使用 Redis 消息队列，不阻塞主流程
- **告警记录**：所有告警记录会存储到数据库中

### 工作流程

1. **任务失败**：Python 执行器检测到任务失败，发送状态更新
2. **检测告警**：Node.js API 接收到失败状态，检查是否需要告警
3. **去重判断**：查询该任务最近一次告警时间
4. **队列消息**：将告警数据推送到 `alerts:queue` 队列
5. **发送告警**：alert-sender 服务从队列获取并发送告警

### 扩展告警发送

当前告警发送器仅在日志中记录告警，你可以在 `alert-sender.js` 的 `sendAlert` 函数中添加实际的告警方式，如：

- 邮件通知
- 钉钉/企业微信机器人
- Slack 消息
- 短信通知

## 技术栈

- **Node.js**: Express, SQLite, ioredis
- **Go**: go-redis, robfig/cron
- **Python**: redis
- **基础设施**: Redis, Docker