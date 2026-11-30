package main

import (
	"fmt"
	"sync"
	"time"
)

func main() {
	stopCh := make(chan struct{})
	jobs := make(chan int, 5)
	var wg sync.WaitGroup

	wg.Add(1)
	go worker(stopCh, jobs, &wg)

	for i := range 5 {
		jobs <- i + 1
	}

	time.Sleep(2000 * time.Millisecond)
	close(stopCh)

	wg.Wait()
	fmt.Println("main: done")
}

func worker(stopCh <-chan struct{}, jobs <-chan int, wg *sync.WaitGroup) {
	defer wg.Done()

	for {
		select {
		case <-stopCh:
			fmt.Println("worker: stop")
			return
		case job := <-jobs:
			done := make(chan struct{})

			go func() {
				time.Sleep(500 * time.Millisecond) // имитация работы
				close(done)
			}()

			select {
			case <-done:
				fmt.Println("job", job, "done")
			case <-time.After(1000 * time.Millisecond):
				fmt.Println("job", job, "timeout")
			case <-stopCh:
				fmt.Println("job", job, "interrupted by stop")
				return
			}
		}
	}
}
