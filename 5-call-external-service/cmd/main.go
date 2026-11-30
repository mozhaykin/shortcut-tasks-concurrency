package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/mozhaykin/shortcut-tasks-concurrency/5-call-external-service/external"
)

const (
	N       = 10
	M       = 4
	K       = 2
	timeout = 3 * time.Second
)

var errPanic = errors.New("panic")

type workerID int

type result struct {
	JobID int
	Value int
	Err   error
}

type stats struct {
	mu      sync.Mutex
	panics  int
	failed  int
	success map[workerID]int
}

type statsSnapshot struct {
	Panics  int
	Failed  int
	Success map[workerID]int
}

func (s *stats) snapshot() statsSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()

	return statsSnapshot{
		Panics:  s.panics,
		Failed:  s.failed,
		Success: maps.Clone(s.success),
	}
}

func (s *stats) recordSuccess(id workerID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.success[id]++
}

func (s *stats) recordPanic() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.panics++
}

func (s *stats) recordFailed() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failed++
}

func main() {
	// Общий timeout
	workCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	// Перестаём брать новые задания по сигналу ОС или по таймауту
	sigCtx, stop := signal.NotifyContext(workCtx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	jobs := make(chan external.Job, N)
	results := make(chan result)
	wg := sync.WaitGroup{}
	st := &stats{
		success: make(map[workerID]int),
	}
	sem := make(chan struct{}, K)

	go producer(sigCtx, jobs)

	for i := range M {
		wg.Add(1)

		go func() {
			defer wg.Done()
			worker(sigCtx, workCtx, jobs, results, st, workerID(i+1), sem)
		}()
	}

	go func() {
		wg.Wait()
		close(results)
	}()

	for r := range results {
		fmt.Println(r)
	}

	if sigCtx.Err() != nil && workCtx.Err() == nil {
		fmt.Println("\nОстановлено по сигналу ОС: текущие задания доработаны")
	}

	fmt.Printf("\n%+v\n", st.snapshot())
}

func producer(sigCtx context.Context, jobs chan<- external.Job) {
	defer close(jobs)

	for i := 1; i <= N; i++ {
		select {
		case <-sigCtx.Done():
			return
		case jobs <- external.Job{ID: i}:
		}
	}
}

func worker(sigCtx, workCtx context.Context, jobs <-chan external.Job, results chan<- result, st *stats, id workerID, sem chan struct{}) {
	for {
		if sigCtx.Err() != nil {
			return
		}

		select {
		case <-sigCtx.Done():
			return
		case job, ok := <-jobs:
			if !ok {
				return
			}

			res := processJob(workCtx, job, sem)

			switch {
			case res.Err == nil:
				st.recordSuccess(id)
			case errors.Is(res.Err, errPanic):
				st.recordPanic()
			case errors.Is(res.Err, context.Canceled) || errors.Is(res.Err, context.DeadlineExceeded):
			default:
				st.recordFailed()
			}

			results <- res
		}
	}
}

// Функция обертка, в которой происходит обработка всех возможных событий из CallExternalService
func processJob(workCtx context.Context, job external.Job, sem chan struct{}) (res result) {
	defer func() {
		if r := recover(); r != nil {
			res = result{
				JobID: job.ID,
				Err:   fmt.Errorf("%w: %v", errPanic, r),
			}
		}
	}()

	select {
	case <-workCtx.Done():
		return result{
			JobID: job.ID,
			Err:   workCtx.Err(),
		}
	case sem <- struct{}{}:
		defer func() {
			<-sem
		}()
	}

	if err := workCtx.Err(); err != nil {
		return result{
			JobID: job.ID,
			Err:   err,
		}
	}

	v, err := external.CallExternalService(workCtx, job)

	return result{
		JobID: job.ID,
		Value: v,
		Err:   err,
	}
}
