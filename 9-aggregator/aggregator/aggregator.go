package aggregator

import (
	"context"
	"sync"
)

// Есть сервис, которому необходимо получить информацию о нескольких пользователях из внешнего API.
// Для каждого пользователя нужно вызвать функцию fetcher.

// Требования:
// 1. Запросы должны выполняться параллельно.
// 2. Количество одновременно работающих запросов не должно превышать concurrency.
// 3. Результаты должны возвращаться в том же порядке, в котором переданы ID.
// 4. При ошибке одного из запросов необходимо отменить остальные запросы.
// 5. При отмене родительского context функция должна корректно завершаться.
// 6. Не должно быть утечек горутин.
// 7. Если все запросы успешны, вернуть результаты и nil.
// 8. Если произошла ошибка, вернуть её вызывающему коду.

type User struct {
	ID   int
	Name string
}

type job struct {
	index int
	id    int
}
type Fetcher func(ctx context.Context, id int) (User, error)

func FetchUsers(
	ctx context.Context,
	ids []int,
	concurrency int,
	fetcher Fetcher,
) ([]User, error) {

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	chIn := make(chan job, len(ids))
	chErr := make(chan error, 1)
	result := make([]User, len(ids))
	wg := &sync.WaitGroup{}

	for n, id := range ids {
		chIn <- job{
			index: n,
			id:    id,
		}
	}
	close(chIn)

	for range concurrency {
		wg.Go(func() {
			for fID := range chIn {
				user, err := fetcher(ctx, fID.id)
				if err != nil {
					select {
					case chErr <- err:
						cancel()
						return
					default:
						return
					}
				}

				result[fID.index] = user
			}
		})
	}

	wg.Wait()

	select {
	case err := <-chErr:
		close(chErr)
		return nil, err
	default:
		return result, nil
	}
}
