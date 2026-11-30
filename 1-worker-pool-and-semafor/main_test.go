package main

import "testing"

func TestWorkerPoolResults(t *testing.T) {
	const n = 100

	results := runWorkerPool(n, 10, 3)

	got := make(map[int]bool)

	for result := range results {
		got[result] = true
	}

	if len(got) != n {
		t.Fatalf("expected %d results, got %d", n, len(got))
	}

	for i := 1; i <= n; i++ {
		if !got[i*i] {
			t.Errorf("missing result: %d", i*i)
		}
	}
}
