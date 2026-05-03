const sqlite3 = require('sqlite3').verbose();
const path = require('path');

const DB_PATH = path.join(__dirname, 'tasks.db');
let db;

function init() {
  return new Promise((resolve, reject) => {
    db = new sqlite3.Database(DB_PATH, (err) => {
      if (err) {
        reject(err);
        return;
      }
      
      db.serialize(() => {
        db.run(`CREATE TABLE IF NOT EXISTS tasks (
          id TEXT PRIMARY KEY,
          name TEXT NOT NULL,
          type TEXT NOT NULL,
          script TEXT NOT NULL,
          cron TEXT,
          dependencies TEXT,
          priority INTEGER DEFAULT 5,
          max_retries INTEGER DEFAULT 3,
          timeout INTEGER DEFAULT 300,
          status TEXT DEFAULT 'pending',
          output TEXT,
          error TEXT,
          created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
          updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )`);
        
        db.run(`CREATE TABLE IF NOT EXISTS task_logs (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          task_id TEXT NOT NULL,
          status TEXT NOT NULL,
          output TEXT,
          error TEXT,
          created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
          FOREIGN KEY (task_id) REFERENCES tasks(id)
        )`);
        
        db.run(`CREATE TABLE IF NOT EXISTS alerts (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          task_id TEXT NOT NULL,
          task_name TEXT NOT NULL,
          error_message TEXT,
          sent_at DATETIME DEFAULT CURRENT_TIMESTAMP,
          FOREIGN KEY (task_id) REFERENCES tasks(id)
        )`);
        
        resolve();
      });
    });
  });
}

function addAlert(taskId, taskName, errorMessage) {
  return new Promise((resolve, reject) => {
    const sql = `INSERT INTO alerts (task_id, task_name, error_message) VALUES (?, ?, ?)`;
    db.run(sql, [taskId, taskName, errorMessage], function(err) {
      if (err) reject(err);
      else resolve(this.lastID);
    });
  });
}

function getLastAlertTime(taskId) {
  return new Promise((resolve, reject) => {
    db.get('SELECT sent_at FROM alerts WHERE task_id = ? ORDER BY sent_at DESC LIMIT 1', [taskId], (err, row) => {
      if (err) reject(err);
      else resolve(row ? row.sent_at : null);
    });
  });
}

function allTasks() {
  return new Promise((resolve, reject) => {
    db.all('SELECT * FROM tasks ORDER BY created_at DESC', (err, rows) => {
      if (err) reject(err);
      else resolve(rows.map(row => ({ ...row, dependencies: JSON.parse(row.dependencies || '[]') })));
    });
  });
}

function getTask(id) {
  return new Promise((resolve, reject) => {
    db.get('SELECT * FROM tasks WHERE id = ?', [id], (err, row) => {
      if (err) reject(err);
      else if (row) resolve({ ...row, dependencies: JSON.parse(row.dependencies || '[]') });
      else resolve(null);
    });
  });
}

function createTask(task) {
  return new Promise((resolve, reject) => {
    const sql = `INSERT INTO tasks (id, name, type, script, cron, dependencies, priority, max_retries, timeout) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`;
    const params = [task.id, task.name, task.type, task.script, task.cron, JSON.stringify(task.dependencies), task.priority, task.maxRetries, task.timeout];
    db.run(sql, params, function(err) {
      if (err) reject(err);
      else getTask(task.id).then(resolve).catch(reject);
    });
  });
}

function updateTask(id, updates) {
  return new Promise((resolve, reject) => {
    const fields = [];
    const values = [];
    
    if (updates.name) { fields.push('name = ?'); values.push(updates.name); }
    if (updates.type) { fields.push('type = ?'); values.push(updates.type); }
    if (updates.script) { fields.push('script = ?'); values.push(updates.script); }
    if (updates.cron !== undefined) { fields.push('cron = ?'); values.push(updates.cron); }
    if (updates.dependencies) { fields.push('dependencies = ?'); values.push(JSON.stringify(updates.dependencies)); }
    if (updates.priority) { fields.push('priority = ?'); values.push(updates.priority); }
    if (updates.maxRetries) { fields.push('max_retries = ?'); values.push(updates.maxRetries); }
    if (updates.timeout) { fields.push('timeout = ?'); values.push(updates.timeout); }
    
    if (fields.length === 0) {
      return getTask(id).then(resolve).catch(reject);
    }
    
    fields.push('updated_at = CURRENT_TIMESTAMP');
    values.push(id);
    
    const sql = `UPDATE tasks SET ${fields.join(', ')} WHERE id = ?`;
    db.run(sql, values, function(err) {
      if (err) reject(err);
      else getTask(id).then(resolve).catch(reject);
    });
  });
}

function updateTaskStatus(id, status, output = '', error = '') {
  return new Promise((resolve, reject) => {
    const sql = `UPDATE tasks SET status = ?, output = ?, error = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?`;
    db.run(sql, [status, output, error, id], function(err) {
      if (err) reject(err);
      else resolve();
    });
  });
}

function deleteTask(id) {
  return new Promise((resolve, reject) => {
    db.run('DELETE FROM tasks WHERE id = ?', [id], function(err) {
      if (err) reject(err);
      else resolve();
    });
  });
}

function getTaskLogs(taskId) {
  return new Promise((resolve, reject) => {
    db.all('SELECT * FROM task_logs WHERE task_id = ? ORDER BY created_at DESC', [taskId], (err, rows) => {
      if (err) reject(err);
      else resolve(rows);
    });
  });
}

function addLog(taskId, status, output = '', error = '') {
  return new Promise((resolve, reject) => {
    const sql = `INSERT INTO task_logs (task_id, status, output, error) VALUES (?, ?, ?, ?)`;
    db.run(sql, [taskId, status, output, error], function(err) {
      if (err) reject(err);
      else resolve();
    });
  });
}

module.exports = { init, allTasks, getTask, createTask, updateTask, updateTaskStatus, deleteTask, getTaskLogs, addLog, addAlert, getLastAlertTime };