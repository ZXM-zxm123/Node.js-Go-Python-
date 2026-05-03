const Redis = require('ioredis');
const db = require('./database');

const REDIS_HOST = process.env.REDIS_HOST || 'localhost';
const REDIS_PORT = process.env.REDIS_PORT || 6379;

const redis = new Redis({ host: REDIS_HOST, port: REDIS_PORT });

async function sendAlert(alertData) {
  console.log(`Sending alert:', alertData);
  
  try {
    await db.addAlert(alertData.taskId, alertData.taskName, alertData.errorMessage);
    
    console.log(`Alert sent successfully for task', alertData.taskId);
    return true;
  } catch (error) {
    console.error('Failed to send alert:', error);
    return false;
  }
}

async function processAlertQueue() {
  console.log('Alert sender started, waiting for alerts...');
  
  while (true) {
    try {
      const [, data] = await redis.brpop('alerts:queue', 0);
      const alertData = JSON.parse(data);
      
      console.log('Processing alert:', alertData);
      await sendAlert(alertData);
      
    } catch (err) {
      console.error('Error in alert processor:', err);
      await new Promise(resolve => setTimeout(resolve, 1000));
    }
  }
}

async function init() {
  await db.init();
  processAlertQueue();
}

init();
