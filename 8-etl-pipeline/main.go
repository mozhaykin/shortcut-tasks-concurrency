package main

import (
	"context"
	"time"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	chanWeb := genWeb(ctx, 500*time.Millisecond)
	chanApp := genApp(ctx, 700*time.Millisecond)

	batches := RunPipeline(ctx, chanWeb, chanApp, 5, 2*time.Second)

	consume(batches)
}
