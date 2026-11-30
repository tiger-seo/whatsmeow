package whatsmeow

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRefreshMediaConnWaitHonorsContext(t *testing.T) {
	cli, frames := lifetimeClient(t)

	holderCtx, stopHolder := context.WithCancel(context.Background())
	defer stopHolder()
	holder := make(chan error, 1)
	go func() {
		_, err := cli.refreshMediaConn(holderCtx, false)
		holder <- err
	}()
	// The holder's media_conn query is on the wire and never answered, so it keeps the lock.
	awaitFrame(t, frames)

	waiterCtx, cancelWaiter := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancelWaiter()
	started := time.Now()
	_, err := cli.refreshMediaConn(waiterCtx, false)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiter returned %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("waiter returned after %s, want shortly after its 50ms deadline", elapsed)
	}
	select {
	case err := <-holder:
		t.Fatalf("holder returned early: %v", err)
	default:
	}
	select {
	case <-frames:
		t.Fatal("waiter sent its own media_conn query")
	default:
	}

	stopHolder()
	select {
	case err := <-holder:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("holder returned %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("holder did not return after cancellation")
	}

	// The lock is free again: a cached connection is returned without a query.
	cached := &MediaConn{TTL: 3600, FetchedAt: time.Now()}
	cli.mediaConnCache = cached
	got, err := cli.refreshMediaConn(context.Background(), false)
	if err != nil || got != cached {
		t.Fatalf("refresh after release returned %v, %v; want the cached connection", got, err)
	}
}

func TestRefreshMediaConnDoneContextDoesNotLock(t *testing.T) {
	cli := &Client{mediaConnCache: &MediaConn{TTL: 3600, FetchedAt: time.Now()}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for i := 0; i < 100; i++ {
		if _, err := cli.refreshMediaConn(ctx, false); !errors.Is(err, context.Canceled) {
			t.Fatalf("attempt %d returned %v, want context.Canceled", i, err)
		}
	}
	// The zero-value lock was never taken by the cancelled calls.
	if _, err := cli.refreshMediaConn(context.Background(), false); err != nil {
		t.Fatalf("refresh with a free lock failed: %v", err)
	}
}
