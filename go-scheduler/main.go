package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/robfig/cron/v3"
)

type Task struct {
	ID           string   `json:"id"`
	Name         string   `json:"name"`
	Type         string   `json:"type"`
	Script       string   `json:"script"`
	Cron         string   `json:"cron"`
	Dependencies []string `json:"dependencies"`
	Priority     int      `json:"priority"`
	MaxRetries   int      `json:"max_retries"`
	Timeout      int      `json:"timeout"`
	Status       string   `json:"status"`
}

type Scheduler struct {
	redisClient *redis.Client
	cron        *cron.Cron
	taskQueue   *PriorityQueue
	mu          sync.Mutex
	taskStatus  map[string]string
}

type PriorityQueue struct {
	tasks []*Task
	mu    sync.Mutex
}

func NewPriorityQueue() *PriorityQueue {
	return &PriorityQueue{
		tasks: make([]*Task, 0),
	}
}

func (pq *PriorityQueue) Push(task *Task) {
	pq.mu.Lock()
	defer pq.mu.Unlock()
	
	pq.tasks = append(pq.tasks, task)
	
	for i := len(pq.tasks) - 1; i > 0; {
		parent := (i - 1) / 2
		if pq.tasks[i].Priority > pq.tasks[parent].Priority {
			pq.tasks[i], pq.tasks[parent] = pq.tasks[parent], pq.tasks[i]
			i = parent
		} else {
			break
		}
	}
}

func (pq *PriorityQueue) Pop() *Task {
	pq.mu.Lock()
	defer pq.mu.Unlock()
	
	if len(pq.tasks) == 0 {
		return nil
	}
	
	task := pq.tasks[0]
	last := len(pq.tasks) - 1
	pq.tasks[0] = pq.tasks[last]
	pq.tasks = pq.tasks[:last]
	
	i := 0
	for {
		left := 2*i + 1
		right := 2*i + 2
		largest := i
		
		if left < len(pq.tasks) && pq.tasks[left].Priority > pq.tasks[largest].Priority {
			largest = left
		}
		if right < len(pq.tasks) && pq.tasks[right].Priority > pq.tasks[largest].Priority {
			largest = right
		}
		
		if largest == i {
			break
		}
		
		pq.tasks[i], pq.tasks[largest] = pq.tasks[largest], pq.tasks[i]
		i = largest
	}
	
	return task
}

func (pq *PriorityQueue) Len() int {
	pq.mu.Lock()
	defer pq.mu.Unlock()
	return len(pq.tasks)
}

func NewScheduler(redisHost, redisPort string) *Scheduler {
	rdb := redis.NewClient(&redis.Options{
		Addr: fmt.Sprintf("%s:%s", redisHost, redisPort),
	})
	
	return &Scheduler{
		redisClient: rdb,
		cron:        cron.New(),
		taskQueue:   NewPriorityQueue(),
		taskStatus:  make(map[string]string),
	}
}

func (s *Scheduler) canRun(task *Task) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	for _, depID := range task.Dependencies {
		if status, ok := s.taskStatus[depID]; !ok || status != "completed" {
			return false
		}
	}
	return true
}

func (s *Scheduler) updateTaskStatus(taskID, status string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.taskStatus[taskID] = status
}

func (s *Scheduler) submitToExecutor(task *Task) error {
	data, err := json.Marshal(task)
	if err != nil {
		return err
	}
	
	ctx := context.Background()
	return s.redisClient.LPush(ctx, "tasks:execute", data).Err()
}

func (s *Scheduler) processNewTasks() {
	ctx := context.Background()
	
	for {
		result, err := s.redisClient.BRPop(ctx, 0, "tasks:new").Result()
		if err != nil {
			log.Printf("Error reading from tasks:new: %v", err)
			time.Sleep(1 * time.Second)
			continue
		}
		
		var task Task
		if err := json.Unmarshal([]byte(result[1]), &task); err != nil {
			log.Printf("Error unmarshaling task: %v", err)
			continue
		}
		
		if task.Cron != "" {
			s.scheduleCronTask(&task)
		} else {
			s.taskQueue.Push(&task)
		}
		
		s.updateTaskStatus(task.ID, "pending")
	}
}

func (s *Scheduler) scheduleCronTask(task *Task) {
	s.cron.AddFunc(task.Cron, func() {
		taskCopy := *task
		taskCopy.ID = fmt.Sprintf("%s-%d", task.ID, time.Now().Unix())
		s.taskQueue.Push(&taskCopy)
		s.updateTaskStatus(taskCopy.ID, "pending")
	})
}

func (s *Scheduler) processQueue() {
	for {
		task := s.taskQueue.Pop()
		if task == nil {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		
		if !s.canRun(task) {
			s.taskQueue.Push(task)
			time.Sleep(500 * time.Millisecond)
			continue
		}
		
		s.updateTaskStatus(task.ID, "running")
		
		if err := s.submitToExecutor(task); err != nil {
			log.Printf("Error submitting task to executor: %v", err)
			s.taskQueue.Push(task)
			s.updateTaskStatus(task.ID, "pending")
		}
	}
}

func (s *Scheduler) processResults() {
	ctx := context.Background()
	
	for {
		result, err := s.redisClient.BRPop(ctx, 0, "tasks:status").Result()
		if err != nil {
			log.Printf("Error reading from tasks:status: %v", err)
			time.Sleep(1 * time.Second)
			continue
		}
		
		var statusUpdate struct {
			TaskID string `json:"taskId"`
			Status string `json:"status"`
		}
		if err := json.Unmarshal([]byte(result[1]), &statusUpdate); err != nil {
			log.Printf("Error unmarshaling status update: %v", err)
			continue
		}
		
		s.updateTaskStatus(statusUpdate.TaskID, statusUpdate.Status)
		
		s.redisClient.LPush(ctx, "tasks:result", result[1])
	}
}

func (s *Scheduler) Start() {
	go s.processNewTasks()
	go s.processQueue()
	go s.processResults()
	s.cron.Start()
	
	log.Println("Go scheduler started")
}

func (s *Scheduler) Stop() {
	ctx := s.cron.Stop()
	<-ctx.Done()
	s.redisClient.Close()
	log.Println("Go scheduler stopped")
}

func main() {
	redisHost := os.Getenv("REDIS_HOST")
	if redisHost == "" {
		redisHost = "localhost"
	}
	redisPort := os.Getenv("REDIS_PORT")
	if redisPort == "" {
		redisPort = "6379"
	}
	
	scheduler := NewScheduler(redisHost, redisPort)
	scheduler.Start()
	
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan
	
	scheduler.Stop()
}