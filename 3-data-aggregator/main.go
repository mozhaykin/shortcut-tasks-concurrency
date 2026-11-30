package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// Смоделируй сервис, который агрегирует данные из трёх «внешних сервисов»:
// fetchProfile(ctx), fetchOrders(ctx), fetchRecs(ctx):
//
// Каждая функция:
// - спит случайное время (до 500–800ms),
// - с некоторой вероятностью «паникует» или возвращает ошибку.
//
// Fan‑out + fan‑in:
// В main (или в обработчике запроса) запусти три горутины для трёх вызовов.
// Используй sync.WaitGroup и/или каналы, чтобы собрать результаты в общую структуру UserData.
// Все три вызова должны уважать общий context.Context с таймаутом (например, 1 секунда).
//
// Ошибки и паники:
// Внутри каждой «внешней» горутины поставь defer + recover, чтобы паника конвертировалась в ошибку и отправлялась обратно через канал ошибок.
// Если любой из сервисов «падает» или возвращает ошибку — агрегатор должен вернуть ошибку или частичный результат.
//
// Graceful shutdown:
// Добавь context верхнего уровня, который можно отменить, имитируя SIGTERM. Например, через time.AfterFunc вызвать cancel().
// При отмене:
// - новые запросы не обрабатываются,
// - текущие — либо успевают за таймаут, либо возвращают ошибку.

// Решение

// UserData — общий результат, который мы собираем из сервисов.
type UserData struct {
	Profile string
	Orders  int
	Recs    string
}

func main() {
	// Контекст остановки приложения.
	shutdownCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Имитация SIGTERM: через 700 мс вызываем cancel().
	// Сервисы работают 500–800 мс, поэтому часть успеет ответить, а часть нет.
	time.AfterFunc(700*time.Millisecond, func() {
		fmt.Println(">>> получен «SIGTERM», останавливаемся")
		cancel()
	})

	// Какие сервисы нужно объединить.
	services := []string{"profile", "orders", "recs"}

	ud, err := Aggregate(shutdownCtx, services)
	if err != nil {
		fmt.Printf("Ошибки:\n%v\n\n", err)
	}

	fmt.Printf("Результат:\n%+v\n", ud)
}

// Aggregate запускает по горутине на каждый сервис и собирает результаты в UserData.
// Возвращает то, что удалось получить, и ошибку, если что-то упало.
func Aggregate(shutdownCtx context.Context, services []string) (UserData, error) {
	// Сервис останавливается — новый запрос не берём.
	if shutdownCtx.Err() != nil {
		return UserData{}, errors.New("сервис останавливается, запрос отклонён")
	}

	// Независимый контекст текущего запроса с таймаутом.
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	var ud UserData
	var wg sync.WaitGroup
	errCh := make(chan error, len(services))

	// Fan-out: по одной горутине на каждый сервис.
	for _, name := range services {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()

			// Паника -> ошибка в канал.
			defer func() {
				if r := recover(); r != nil {
					errCh <- fmt.Errorf("%s: паника: %v", name, r)
				}
			}()

			// Каждый сервис пишет в своё поле data.
			var err error

			switch name {
			case "profile":
				ud.Profile, err = fetchProfile(ctx)
			case "orders":
				ud.Orders, err = fetchOrders(ctx)
			case "recs":
				ud.Recs, err = fetchRecs(ctx)
			default:
				err = errors.New("неизвестный сервис")
			}

			if err != nil {
				errCh <- fmt.Errorf("%s: %w", name, err)
			}
		}(name)
	}

	// Fan-in: ждём все горутины и собираем ошибки.
	wg.Wait()
	close(errCh)

	var errs []error

	for err := range errCh {
		errs = append(errs, err)
	}

	return ud, errors.Join(errs...)
}

func fetchProfile(ctx context.Context) (string, error) {
	if err := simulate(ctx); err != nil {
		return "", err
	}

	return "Алиса", nil
}

func fetchOrders(ctx context.Context) (int, error) {
	if err := simulate(ctx); err != nil {
		return 0, err
	}

	return 1, nil
}

func fetchRecs(ctx context.Context) (string, error) {
	if err := simulate(ctx); err != nil {
		return "", err
	}

	return "книга", nil
}

// simulate имитирует работу внешнего сервиса:
// спит 500–800 мс (но прерывается по ctx), потом с некоторой вероятностью паникует или падает с ошибкой.
func simulate(ctx context.Context) error {
	select {
	case <-time.After(time.Duration(500+rand.Intn(301)) * time.Millisecond):
		// Проверка контекста на случай, если оба case были готовы и случайным образом выбрался первый.
		if err := ctx.Err(); err != nil {
			return err
		}
	case <-ctx.Done():
		return ctx.Err()
	}

	n := rand.Intn(100)

	if n < 10 {
		panic("что-то пошло совсем не так")
	}
	if n < 30 {
		return errors.New("сервис вернул ошибку")
	}

	return nil
}
