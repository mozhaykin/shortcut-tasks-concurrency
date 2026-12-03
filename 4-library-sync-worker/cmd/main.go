package main

import (
	"log"

	"github.com/mozhaykin/shortcut-tasks-concurrency/4-library-sync-worker/syncworker"
)

func main() {
	pool, err := syncworker.NewWorkerPoolStart(3, 5)
	if err != nil {
		log.Fatalf("syncworker.NewWorkerPool: %v", err)
	}

	defer pool.Stop()

	for range 5 {
		err = pool.AddTask(syncworker.NewTaskSleep())
		if err != nil {
			log.Printf("pool.AddTask: %v", err)
		}
	}
}
