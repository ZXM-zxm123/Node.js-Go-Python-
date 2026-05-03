const express = require('express');
const bodyParser = require('body-parser');
const cors = require('cors');
const Redis = require('ioredis');
const { v4: uuidv4 } = require('uuid');
const db = require('./database');

const app = express();
const PORT = process.env.PORT || 3000;
const REDIS_HOST = process.env.REDIS_HOST || 'localhost';
const REDIS_PORT = process.env.REDIS_PORT || 6379;
const ALERT_DEDUPLICATION_MINUTES = 10;
const BATCH_SIZE = 10;
const BATCH_INTERVAL_MS = 2000;

const redis = new Redis({ host: REDIS_HOST, port: REDIS_PORT });
const resultBuffer = [];
let lastFlushTime = Date.now();

app.use(cors());
app.use(bodyParser.json());

app.get('/api/tasks', async (req, res) => {
  try {
    const tasks = await db.allTasks();
    res.json(tasks);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/tasks/:id', async (req, res) => {
  try {
    const task = await db.getTask(req.params.id);
    if (!task) {
      return res.status(404).json({ error: 'Task not found' });
    }
    res.json(task);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.post('/api/tasks', async (req, res) => {
  const { name, type, script, cron, dependencies = [], priority = 5, maxRetries = 3, timeout = 300 } = req.body;

  if (!name || !type || !script) {
    return res.status(400).json({ error: 'Name, type, and script are required' });
  }

  try {
    const id = uuidv4();
    const task = await db.createTask({
      id, name, type, script, cron, dependencies, priority, maxRetries, timeout
    });

    await redis.lpush('tasks:new', JSON.stringify(task));
    res.status(201).json(task);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.put('/api/tasks/:id', async (req, res) => {
  try {
    const task = await db.updateTask(req.params.id, req.body);
    if (!task) {
      return res.status(404).json({ error: 'Task not found' });
    }
    res.json(task);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.delete('/api/tasks/:id', async (req, res) => {
  try {
    await db.deleteTask(req.params.id);
    res.status(204).end();
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/tasks/:id/logs', async (req, res) => {
  try {
    const logs = await db.getTaskLogs(req.params.id);
    res.json(logs);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

async function shouldSendAlert(taskId) {
  const lastAlertTime = await db.getLastAlertTime(taskId);
  if (!lastAlertTime) return true;

  const now = new Date();
  const last = new Date(lastAlertTime);
  const diffMinutes = (now - last) / (1000 * 60);

  return diffMinutes > ALERT_DEDUPLICATION_MINUTES;
}

async function queueAlert(taskId, taskName, errorMessage) {
  const alertData = {
    taskId,
    taskName,
    errorMessage,
    timestamp: new Date().toISOString()
  };
  await redis.lpush('alerts:queue', JSON.stringify(alertData));
  console.log(`Alert queued for task ${taskId}`);
}

function addToBuffer(result) {
  resultBuffer.push(result);

  if (resultBuffer.length >= BATCH_SIZE) {
    flushBuffer();
  }
}

async function flushBuffer(force = false) {
  if (!force && resultBuffer.length < BATCH_SIZE) {
    if (Date.now() - lastFlushTime < BATCH_INTERVAL_MS) {
      return;
    }
  }

  if (resultBuffer.length === 0) {
    return;
  }

  const toProcess = resultBuffer.splice(0, resultBuffer.length);
  lastFlushTime = Date.now();

  const taskStatusUpdates = [];
  const logsToAdd = [];

  for (const result of toProcess) {
    taskStatusUpdates.push({
      taskId: result.taskId,
      status: result.status,
      output: result.output || '',
      error: result.error || ''
    });

    logsToAdd.push({
      taskId: result.taskId,
      status: result.status,
      output: result.output || '',
      error: result.error || ''
    });

    if (result.status === 'failed') {
      try {
        const task = await db.getTask(result.taskId);
        if (task && await shouldSendAlert(result.taskId)) {
          await queueAlert(result.taskId, task.name, result.error || 'Unknown error');
        }
      } catch (err) {
        console.error('Error checking alert condition:', err);
      }
    }
  }

  try {
    await db.updateTasksStatusBatch(taskStatusUpdates);
    console.log(`Batch updated ${taskStatusUpdates.length} task statuses`);
  } catch (err) {
    console.error('Failed to batch update task statuses:', err);
    for (const update of taskStatusUpdates) {
      try {
        await db.updateTaskStatus(update.taskId, update.status, update.output, update.error);
      } catch (e) {
        console.error(`Failed to update task ${update.taskId}:`, e);
      }
    }
  }

  try {
    await db.addLogsBatch(logsToAdd);
    console.log(`Batch added ${logsToAdd.length} logs`);
  } catch (err) {
    console.error('Failed to batch add logs:', err);
    for (const log of logsToAdd) {
      try {
        await db.addLog(log.taskId, log.status, log.output, log.error);
      } catch (e) {
        console.error(`Failed to add log for task ${log.taskId}:`, e);
      }
    }
  }
}

async function processResultQueue() {
  console.log('Starting result queue processor with batch writing');

  setInterval(() => {
    flushBuffer();
  }, BATCH_INTERVAL_MS);

  while (true) {
    try {
      const result = await redis.brpop('tasks:result', 1);
      if (result) {
        const [, data] = result;
        const parsed = JSON.parse(data);
        addToBuffer(parsed);
      }
    } catch (err) {
      console.error('Error processing result queue:', err);
      await new Promise(resolve => setTimeout(resolve, 1000));
    }
  }
}

async function init() {
  await db.init();
  processResultQueue();
  app.listen(PORT, () => {
    console.log(`Node.js API server running on http://localhost:${PORT}`);
  });
}

init();