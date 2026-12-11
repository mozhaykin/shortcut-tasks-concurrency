package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/mozhaykin/shortcut-tasks-concurrency/9-aggregator/aggregator"
)

func main() {
	ctx := context.Background()

	ids := []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	const concurrency = 3

	users, err := aggregator.FetchUsers(ctx, ids, concurrency, fetcher)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println(users)
}

func fetcher(ctx context.Context, id int) (aggregator.User, error) {
	select {
	case <-ctx.Done():
		return aggregator.User{}, fmt.Errorf("ctx canceled")
	case <-time.After(time.Second):
	}

	select {
	case <-ctx.Done():
		return aggregator.User{}, fmt.Errorf("ctx canceled")
	default:
		return aggregator.User{
			ID:   id,
			Name: fmt.Sprintf("User-%d", id),
		}, nil
	}
}
