package syncworker

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// Написать асинхронный обработчик задач как библиотеку
// Клиент передаёт на вход некоторый объект (Task) с данными для выполнения задачи
// в нашем примере будем использовать пустую структуру.

// Обработчик одновременно может обрабатывать не более N задач
// и не более X задач могут быть поставлены в очередь на обработку.
// Если нет места в очереди, сразу возвращаем клиенту ошибку.

// Задача берется в обработку если имеются на это свободные обработчики.
// Имитируем длительность обработки через time.Sleep(5*time.Second).
// Как только очередная задача выполнилась – берём следующую задачу из очереди.
// Если в очереди пусто, ожидаем новых задач от клиентов.

//const sleep = 5
//
//type TaskI interface {
//	Do()
//}
//
//type Task struct{}
//
//func (t Task) Do() {
//	time.Sleep(sleep * time.Second)
//}

// Решение. Без контекста и отмены задач по таймауту:

const sleep = 5

var (
	ErrInvalidConfig = errors.New("invalid worker pool configuration")
	ErrStopped       = errors.New("worker pool stopped")
	ErrQueueFull     = errors.New("queue is full")
)

type Task interface {
	Do()
}

type SleepTask struct{}

func NewSleepTask() *SleepTask {
	return &SleepTask{}
}

func (t *SleepTask) Do() {
	fmt.Println("Start")
	time.Sleep(sleep * time.Second)
	fmt.Println("Done")
}

type WorkerPool struct {
	tasks   chan Task
	wg      sync.WaitGroup
	stopped bool
	mu      sync.Mutex
}

func NewWorkerPool() *WorkerPool {
	return &WorkerPool{}
}

func (w *WorkerPool) Start(workersCount, queueSize int) error {
	if workersCount <= 0 || queueSize < 0 {
		return ErrInvalidConfig
	}

	w.tasks = make(chan Task, queueSize)

	for range workersCount {
		w.wg.Add(1)
		go func() {
			defer w.wg.Done()
			w.worker()
		}()
	}

	return nil
}

func (w *WorkerPool) AddTask(t Task) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.stopped {
		return ErrStopped
	}

	select {
	case w.tasks <- t:
		return nil
	default:
		return ErrQueueFull
	}
}

func (w *WorkerPool) Stop() {
	w.mu.Lock()

	if !w.stopped {
		w.stopped = true
		close(w.tasks)
	}

	w.mu.Unlock()

	w.wg.Wait()
}

func (w *WorkerPool) worker() {
	for t := range w.tasks {
		t.Do()
	}
}
