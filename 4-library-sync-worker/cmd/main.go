package main

import (
	"log"

	"github.com/mozhaykin/shortcut-tasks-concurrency/4-library-sync-worker/syncworker"
)

func main() {
	pool := syncworker.NewWorkerPool()

	err := pool.Start(3, 5)
	if err != nil {
		log.Fatalf("syncworker.NewWorkerPool: %v", err)
	}
	defer pool.Stop()

	for range 5 {
		err = pool.AddTask(syncworker.NewSleepTask())
		if err != nil {
			log.Printf("pool.AddTask: %v", err)
		}
	}
}
