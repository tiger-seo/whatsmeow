package whatsmeow

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRefreshMediaConnWaitHonorsContext(t *testing.T) {
	cached := &MediaConn{TTL: 3600, FetchedAt: time.Now()}
	cli := &Client{mediaConnCache: cached}
	// Stand in for another caller whose media_conn query is still running.
	if err := cli.mediaConnLock.Lock(context.Background()); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	started := time.Now()
	_, err := cli.refreshMediaConn(ctx, false)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiter returned %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("waiter returned after %s, want shortly after its 50ms deadline", elapsed)
	}

	cli.mediaConnLock.Unlock()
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
