package repository

import (
	"os"
	"strconv"
	"fmt"
	"errors"
	"time"
	"sync"
	"math/rand"

	"KasperskyContainerSecurity/pkg/logger"

)

const (
	QUEUED = "queued"
	RUNNING = "running"
	DONE = "done"
	FAILED = "failed"
)

type Task struct{
	ID string
	Payload string
	MaxRetries int
	Retries int
	State string
}


type RepositoryLayer struct{
	taskChannel chan Task
	states map[string]*Task
	mu sync.RWMutex
	isClosed bool
	stopChannel chan struct{}
	wg sync.WaitGroup
	log *logger.SlogLogger
}

type Repository interface{
	AddTaskToQueue(task Task) error
	StartWorkers(workers int)
	GracefulShutdown()
	WorkerRun(i int)
	CalculateBackoff(MaxRetries, Retries int) (time.Duration, bool)
	Simulation() error
	SetState(id, state string)
}

func NewRepositoryLayer(log *logger.SlogLogger) *RepositoryLayer{
	queueSize := os.Getenv("QUEUE_SIZE")
	size, err := strconv.Atoi(queueSize)
	if err != nil{
		log.Error("convert str to int failed", err)
	}
	return &RepositoryLayer{taskChannel: make(chan Task, size), stopChannel: make(chan struct{}), states:make(map[string]*Task), log:log}
}

func (t *RepositoryLayer) AddTaskToQueue(task Task) error {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.isClosed{
		return errors.New("queue is closed")
	}
	select{
	case t.taskChannel <- task:
		t.SetState(task.ID, QUEUED)
		return nil
	default:
		return errors.New("can't add a task to queue")
	}
}


func (t *RepositoryLayer) StartWorkers(workers int){
	for i := range workers{
		t.wg.Add(1)
		go t.WorkerRun(i)
	}
}

func (t *RepositoryLayer) WorkerRun(i int){
	fmt.Println(i, "-th worker is running")
	defer t.wg.Done()
	for {
		select{
		case task, ok := <-t.taskChannel:
			if !ok {
				t.log.Info("task channel is closed")
				return
			}
			task.Retries++
			t.SetState(task.ID, RUNNING)

			err := t.Simulation()
			if err != nil{
				t.log.Error("simulation:", err)
				timeDuration, ableToRun := t.CalculateBackoff(task.MaxRetries, task.Retries)
				if ableToRun{
					time.Sleep(timeDuration)
					t.AddTaskToQueue(task)
				} else {
					t.SetState(task.ID, FAILED)
					t.log.Info("task's retries exceeded max retries")
				}
			} else {
				t.SetState(task.ID, DONE)
				t.log.Info("task is done", task.ID)
			}
		case <-t.stopChannel:
			t.log.Info("case stopChannel")
			return
		}
	}
}

func (t *RepositoryLayer) CalculateBackoff(MaxRetries, Retries int) (time.Duration, bool){
	if Retries > MaxRetries{
		return 0, false
	}

	const baseTimeDuration = 100 * time.Millisecond
	power := 1 << Retries
	calculatedTimeDuration := time.Duration(power) * baseTimeDuration
	maxTimeDuration := 30 * time.Second
    if calculatedTimeDuration > maxTimeDuration {
        calculatedTimeDuration = maxTimeDuration
    }

	jitter := rand.Float64() * 0.5 * float64(calculatedTimeDuration) 
    totalTimeDuration := calculatedTimeDuration + time.Duration(jitter)

    return totalTimeDuration, true

}

func (t *RepositoryLayer) Simulation() error {
	workDuration := time.Duration(100 + rand.Intn(400)) * time.Millisecond
	time.Sleep(workDuration)

	if rand.Float64() <= 0.2 {
		return errors.New("simulation failed")
	}

	return nil
}

func (t *RepositoryLayer) GracefulShutdown(){
	t.mu.Lock()
	t.isClosed = true

	close(t.taskChannel)
	close(t.stopChannel)
	t.mu.Unlock()
	t.wg.Wait()
	t.log.Info("all workers stopped")
}

func (t *RepositoryLayer) SetState(id, state string){
	t.mu.RLock()
	if task, exists := t.states[id]; exists{
		task.State = state
	}
	t.mu.RUnlock()
}