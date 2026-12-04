package syncworker

import (
	"errors"
	"fmt"
	"log"
	"runtime/debug"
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

const sleep = 5 * time.Second

var (
	ErrInvalidConfig = errors.New("invalid worker pool configuration")
	ErrStopped       = errors.New("worker pool stopped")
	ErrQueueFull     = errors.New("queue is full")
	ErrNilTask       = errors.New("nil task")
)

type Task interface {
	Do()
}

type TaskSleep struct{}

func (t *TaskSleep) Do() {
	fmt.Println("Start")
	time.Sleep(sleep)
	fmt.Println("Done")
}

func NewTaskSleep() *TaskSleep {
	return &TaskSleep{}
}

type WorkerPool struct {
	chanTasks chan Task
	wg        sync.WaitGroup
	stopped   bool
	mu        sync.Mutex
}

func NewWorkerPoolStart(n, x int) (*WorkerPool, error) {
	if n <= 0 || x <= 0 {
		return nil, ErrInvalidConfig
	}

	wp := &WorkerPool{
		chanTasks: make(chan Task, x),
	}

	for range n {
		wp.wg.Go(wp.worker)
	}

	return wp, nil
}

func (wp *WorkerPool) AddTask(t Task) error {
	if t == nil {
		return ErrNilTask
	}

	wp.mu.Lock()
	defer wp.mu.Unlock()

	if wp.stopped {
		return ErrStopped
	}

	select {
	case wp.chanTasks <- t:
		return nil
	default:
		return ErrQueueFull
	}
}

func (wp *WorkerPool) Stop() {
	wp.mu.Lock()

	if !wp.stopped {
		wp.stopped = true
		close(wp.chanTasks)
	}

	wp.mu.Unlock()

	wp.wg.Wait()
}

func (wp *WorkerPool) worker() {
	for task := range wp.chanTasks {
		runTask(task)
	}
}

func runTask(task Task) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("task panic: %v\n%s", r, debug.Stack())
		}

	}()

	task.Do()
}
