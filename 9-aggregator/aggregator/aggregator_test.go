package aggregator

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

func TestFetchUsers_Order(t *testing.T) {
	ids := []int{1, 2, 3, 4, 5}

	// Чем меньше ID, тем дольше выполняется запрос.
	fetcher := func(ctx context.Context, id int) (User, error) {
		time.Sleep(time.Duration(6-id) * 20 * time.Millisecond)

		return User{
			ID:   id,
			Name: fmt.Sprintf("User-%d", id),
		}, nil
	}

	users, err := FetchUsers(
		context.Background(),
		ids,
		3,
		fetcher,
	)
	if err != nil {
		t.Fatal(err)
	}

	for i, user := range users {
		if user.ID != ids[i] {
			t.Fatalf(
				"expected ID %d, got %d",
				ids[i], user.ID,
			)
		}
	}
}

func TestFetchUsers_Concurrency(t *testing.T) {
	var active atomic.Int32
	var maxActive atomic.Int32

	fetcher := func(ctx context.Context, id int) (User, error) {
		current := active.Add(1)
		defer active.Add(-1)

		for {
			old := maxActive.Load()
			if current <= old ||
				maxActive.CompareAndSwap(old, current) {
				break
			}
		}

		time.Sleep(50 * time.Millisecond)

		return User{ID: id}, nil
	}

	_, err := FetchUsers(
		context.Background(),
		[]int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
		3,
		fetcher,
	)
	if err != nil {
		t.Fatal(err)
	}

	if got := maxActive.Load(); got > 3 {
		t.Fatalf("expected max 3 workers, got %d", got)
	}
}

func TestFetchUsers_Error(t *testing.T) {
	expectedErr := errors.New("API unavailable")

	fetcher := func(ctx context.Context, id int) (User, error) {
		if id == 2 {
			return User{}, expectedErr
		}

		select {
		case <-ctx.Done():
			return User{}, ctx.Err()
		case <-time.After(time.Second):
			return User{ID: id}, nil
		}
	}

	_, err := FetchUsers(
		context.Background(),
		[]int{1, 2, 3, 4, 5},
		2,
		fetcher,
	)

	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected API error, got %v", err)
	}
}

func TestFetchUsers_EmptyInput(t *testing.T) {
	users, err := FetchUsers(
		context.Background(),
		nil,
		3,
		func(ctx context.Context, id int) (User, error) {
			return User{}, nil
		},
	)

	if err != nil {
		t.Fatal(err)
	}

	if len(users) != 0 {
		t.Fatalf("expected empty result")
	}
}

func TestFetchUsers_ContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	fetcher := func(ctx context.Context, id int) (User, error) {
		<-ctx.Done()
		return User{}, ctx.Err()
	}

	cancel()

	_, err := FetchUsers(ctx, []int{1, 2}, 2, fetcher)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}
