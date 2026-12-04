package main

import (
	"time"

	"github.com/mozhaykin/shortcut-tasks-concurrency/6-metrics-queue/queue"
)

func main() {
	pool := queue.NewWorkerPool()
	pool.Start()

	for i := range 20 {
		time.Sleep(5 * time.Second)
		pool.ChanInMetrics <- queue.NewMetrics(i + 1)
	}
}
