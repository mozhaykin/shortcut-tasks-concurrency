package queue

import (
	"fmt"
	"math/rand"
	"time"
)

// Необходимо реализовать систему обработки метрик на Go.

// В системе есть 10 воркеров, каждый из которых обрабатывает одну метрику за 30-70 секунд.

// Метрики поступают в систему каждые 5 секунд, то есть в среднем 12 метрик в минуту.
// Для передачи метрик используется небуферизованный канал.

// metrics 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15
// workers 1 2 3 4 5 6 7 8 9 10       1  2  3

var (
	minT = 30
	maxT = 70
)

type MetricsI interface {
	Do()
}

type Metrics struct {
	id int
}

func NewMetrics(id int) MetricsI {
	return &Metrics{id: id}
}

func (m *Metrics) Do() {
	fmt.Println("start: ", m.id)
	<-time.After(time.Duration(minT+rand.Intn(maxT-minT+1)) * time.Second)
	fmt.Println("stop: ", m.id)
}

type WorkerPool struct {
	ChanInMetrics   chan MetricsI
	ChanLastMetrics chan MetricsI
}

func NewWorkerPool() *WorkerPool {
	return &WorkerPool{
		ChanInMetrics:   make(chan MetricsI),
		ChanLastMetrics: make(chan MetricsI, 1),
	}
}

func (wp *WorkerPool) Start() {
	go wp.getLastMetric()

	for range 10 {
		go func() {
			wp.worker()
		}()
	}
}

func (wp *WorkerPool) getLastMetric() {
	for m := range wp.ChanInMetrics {
		select {
		case wp.ChanLastMetrics <- m:
		default:
			<-wp.ChanLastMetrics
			wp.ChanLastMetrics <- m
		}
	}
}

func (wp *WorkerPool) worker() {
	for m := range wp.ChanLastMetrics {
		m.Do()
	}
}
