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

const redis = new Redis({ host: REDIS_HOST, port: REDIS_PORT });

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

async function processResultQueue() {
  while (true) {
    try {
      const [, data] = await redis.brpop('tasks:result', 0);
      const result = JSON.parse(data);
      
      await db.updateTaskStatus(result.taskId, result.status, result.output || '', result.error || '');
      
      await db.addLog(result.taskId, result.status, result.output || '', result.error || '');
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