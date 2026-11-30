package main

import (
	"fmt"
	"sync"
	"time"
)

// Реализуй систему:
// Есть генератор задач (main), который создаёт N "заданий" (например, числа от 1 до N).
// Есть канал jobs для заданий.
// Есть M воркеров (горутин), каждая читает из jobs, обрабатывает (например, возводит число в квадрат с time.Sleep), пишет результат в канал results.

// Условия:
// Используй буферизованный канал jobs (ёмкость выбрать разумно).
// После отправки всех задач jobs закрывается.
// Отдельная горутина читает из results и печатает результаты.
// WaitGroup используется, чтобы дождаться окончания всех воркеров и закрыть results.

// Расширения:
// Сделай версию, где results не буферизован, и сравни поведение (блокировки/порядок вывода).
// Добавь ограничение на одновременное количество "тяжёлых" задач через дополнительный семафор‑канал.

func main() {
	const (
		taskCount      = 100
		workerCount    = 10
		maxConcurrency = 3
	)

	results := runWorkerPool(taskCount, workerCount, maxConcurrency)

	for result := range results {
		fmt.Println(result)
	}
}

func runWorkerPool(taskCount, workerCount, maxConcurrency int) <-chan int {
	if taskCount < 0 {
		panic("task count cannot be negative")
	}
	if workerCount <= 0 {
		panic("worker count must be positive")
	}
	if maxConcurrency <= 0 {
		panic("max concurrency must be positive")
	}

	jobs := make(chan int, workerCount)
	results := make(chan int)

	sem := make(chan struct{}, maxConcurrency)

	var wg sync.WaitGroup

	for range workerCount {
		wg.Add(1)
		go func() {
			defer wg.Done()
			worker(jobs, results, sem)
		}()
	}

	go func() {
		for i := range taskCount {
			jobs <- i + 1
		}
		close(jobs)

		wg.Wait()
		close(results)
	}()

	return results
}

func worker(jobs <-chan int, results chan<- int, sem chan struct{}) {
	for n := range jobs {
		sem <- struct{}{}
		func() {
			defer func() {
				<-sem
			}()
			time.Sleep(100 * time.Millisecond)
		}()

		results <- n * n
	}
}
