package main

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"golang.org/x/sync/errgroup"
)

// Требования:
//
// 1. Базовый fan-out / fan-in.
// Есть слайс из N URL. Запустить загрузку всех параллельно, собрать результаты.
// Результаты должны лежать в том же порядке, что и входные URL
// (подсказка: не нужен mutex, если каждая горутина пишет в свой индекс слайса).
//
// 2. Ограничение параллелизма.
// Одновременно выполняется не более K запросов.
//
// 3. Остановка при первой ошибке.
// Как только любой fetch вернул ошибку, остальные запросы отменяются через context.WithCancel, новые не стартуют.
// Функция возвращает первую ошибку.
//
// 4. Таймаут на каждый запрос.
// Каждый fetch получает собственный context.WithTimeout (например, 300 мс), плюс общий таймаут на всю операцию.
//
// 5. Без утечек.
// Проверить, что после возврата функции не осталось живых горутин (runtime.NumGoroutine() до и после, а потом goleak).
//
// Усложнение (по желанию)
// Переписать этап 3 через golang.org/x/sync/errgroup и посмотреть, сколько кода ушло.
// Это как раз то, что часто спрашивают: «а как бы ты сделал без errgroup и что она делает под капотом».

const (
	N            = 10
	K            = 3
	fullTimeout  = 3 * time.Second
	fetchTimeout = 600 * time.Millisecond
)

func fetch(ctx context.Context, url string) (string, error) {
	select {
	case <-time.After(time.Duration(100+rand.Intn(400)) * time.Millisecond):
		if rand.Intn(10) == 0 {
			return "", fmt.Errorf("fetch %s: failed", url)
		}
		return "body of " + url, nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func workerPool(ctx context.Context, urls []string) ([]string, error) {
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(K)

	results := make([]string, len(urls))
	var interruptErr error

loop:
	for i, url := range urls {
		select {
		case <-ctx.Done():
			interruptErr = ctx.Err()
			break loop
		default:
		}

		g.Go(func() error {
			fctx, fcancel := context.WithTimeout(ctx, fetchTimeout)
			defer fcancel()

			res, err := fetch(fctx, url)
			if err != nil {
				return err
			}

			results[i] = res
			return nil
		})
	}

	// первая ошибка fetch (errgroup сам отменит ctx и дождётся всех горутин)
	if err := g.Wait(); err != nil {
		return nil, err
	}

	// отмена по общему таймауту/родителю без ошибок fetch
	if interruptErr != nil {
		return nil, interruptErr
	}

	return results, nil
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), fullTimeout)
	defer cancel()
	urls := make([]string, 0, N)

	for i := range N {
		urls = append(urls, fmt.Sprintf("url-%d", i))
	}

	results, err := workerPool(ctx, urls)
	if err != nil {
		fmt.Printf("workerPool: %v\n", err)
		return
	}

	fmt.Println(results)
}
