package main

import (
	"context"
	"log"
	"math/rand"
	"strconv"
	"sync"
	"time"
)

//   genWeb   ─ normalize ─┐
//                         ├─ merge (fan-in) ─ Event ── batch(size + timeout) ─ consume
//   genApp   ─ normalize ─┘

// --- Структуры источников: разная форма, близкий смысл ---

type WebEvent struct {
	SessionID string
	URL       string
	TS        int64 // unix seconds
}

type AppEvent struct {
	DeviceID  string
	Screen    string
	EventTime time.Time
}

// --- Общий нормализованный вид ---

type Event struct {
	Source string // web      | app
	UserID string // sessions | device
	Action string // url      | screen
	At     time.Time
}

// --- Генераторы ---

func genWeb(ctx context.Context, every time.Duration) <-chan WebEvent {
	out := make(chan WebEvent)
	go func() {
		defer close(out)
		t := time.NewTicker(every)
		defer t.Stop()
		i := 0
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				i++
				ev := WebEvent{
					SessionID: "web-" + strconv.Itoa(i),
					URL:       "/p/" + strconv.Itoa(rand.Intn(5)),
					TS:        time.Now().Unix(),
				}
				// Отправку тоже прикрываем ctx, иначе на отмене
				// горутина зависнет на out <- ev, если читателя уже нет.
				select {
				case out <- ev:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return out
}

func genApp(ctx context.Context, every time.Duration) <-chan AppEvent {
	out := make(chan AppEvent)
	go func() {
		defer close(out)
		t := time.NewTicker(every)
		defer t.Stop()
		i := 0
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				i++
				ev := AppEvent{
					DeviceID:  "dev-" + strconv.Itoa(i),
					Screen:    "screen_" + strconv.Itoa(rand.Intn(5)),
					EventTime: time.Now(),
				}
				select {
				case out <- ev:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return out
}

func consume(in <-chan []Event) {
	n := 0
	for b := range in {
		n++
		web, app := 0, 0
		for _, e := range b {
			switch e.Source {
			case "web":
				web++
			case "app":
				app++
			}
		}
		log.Printf("batch #%d: %d событий (web=%d app=%d)", n, len(b), web, app)
	}
	log.Printf("готово, всего батчей: %d", n)
}

func normalizeWeb(ctx context.Context, in <-chan WebEvent) <-chan Event {
	out := make(chan Event)

	go func() {
		defer close(out)

		for webEvent := range in {
			select {
			case <-ctx.Done():
				return
			case out <- Event{
				Source: "web",
				UserID: webEvent.SessionID,
				Action: webEvent.URL,
				At:     time.Unix(webEvent.TS, 0),
			}:
			}
		}
	}()

	return out
}

func normalizeApp(ctx context.Context, in <-chan AppEvent) <-chan Event {
	out := make(chan Event)

	go func() {
		defer close(out)

		for appEvent := range in {
			select {
			case <-ctx.Done():
				return
			case out <- Event{
				Source: "app",
				UserID: appEvent.DeviceID,
				Action: appEvent.Screen,
				At:     appEvent.EventTime,
			}:
			}
		}
	}()

	return out
}

func merge(ctx context.Context, c1, c2 <-chan Event) <-chan Event {
	out := make(chan Event)

	wg := sync.WaitGroup{}
	wg.Add(2)

	go func() {
		defer wg.Done()

		for {
			select {
			case <-ctx.Done():
				return
			case e, ok := <-c1:
				if ok {
					select {
					case out <- e:
					case <-ctx.Done():
					}
				} else {
					return
				}
			}
		}
	}()

	go func() {
		defer wg.Done()

		for {
			select {
			case <-ctx.Done():
				return
			case e, ok := <-c2:
				if ok {
					select {
					case out <- e:
					case <-ctx.Done():
					}
				} else {
					return
				}
			}
		}
	}()

	go func() {
		wg.Wait()
		close(out)
	}()

	return out
}

func batch(in <-chan Event, size int, timeout time.Duration) <-chan []Event {
	events := make([]Event, 0, size)
	out := make(chan []Event)
	timer := time.NewTimer(timeout)

	go func() {
		defer close(out)
		defer timer.Stop()

		for {
			select {
			case <-timer.C:
				if len(events) > 0 {
					out <- events
					events = make([]Event, 0, size)
				}
				timer.Reset(timeout)
			case event, ok := <-in:
				if !ok {
					if len(events) > 0 {
						out <- events
					}
					return
				}

				events = append(events, event)
				if len(events) == cap(events) {
					out <- events
					events = make([]Event, 0, size)
					timer.Reset(timeout)
				}
			}
		}
	}()

	return out
}

func RunPipeline(ctx context.Context, web <-chan WebEvent, app <-chan AppEvent, batchSize int, batchTimeout time.Duration) <-chan []Event {
	c1 := normalizeWeb(ctx, web)
	c2 := normalizeApp(ctx, app)

	chanEvent := merge(ctx, c1, c2)

	return batch(chanEvent, batchSize, batchTimeout)
}
