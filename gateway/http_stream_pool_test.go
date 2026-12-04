package gateway

import (
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
)

// newPipeStreamClient returns a stream client limited to one connection,
// dialing in-memory pipes, and counts its dials.
func newPipeStreamClient(t *testing.T, dials *int) *streamClient {
	t.Helper()
	s := newStreamClient(func(time.Time) (net.Conn, error) {
		*dials++
		client, server := net.Pipe()
		t.Cleanup(func() { _ = server.Close() })
		return client, nil
	})
	s.maxConns = 1
	t.Cleanup(s.Close)
	return s
}

func TestStreamClientWaitsForAFreeConnection(t *testing.T) {
	var dials int
	s := newPipeStreamClient(t, &dials)
	held, err := s.acquire(time.Time{}, false)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := s.acquire(time.Now().Add(20*time.Millisecond), false); !errors.Is(err, fasthttp.ErrTimeout) {
		t.Fatalf("acquire past the deadline = %v, want ErrTimeout", err)
	}

	got := make(chan *streamConn)
	go func() {
		sc, err := s.acquire(time.Time{}, false)
		if err != nil {
			t.Error(err)
		}
		got <- sc
	}()
	time.Sleep(20 * time.Millisecond)
	s.release(held, true)
	select {
	case sc := <-got:
		if sc != held || !sc.reused {
			t.Fatal("waiter did not get the connection released to the pool")
		}
		s.release(sc, false)
	case <-time.After(2 * time.Second):
		t.Fatal("waiter not woken by a released connection")
	}
	if dials != 1 {
		t.Fatalf("dials = %d, want 1", dials)
	}

	// The closed connection freed its slot: a fresh acquire dials at once.
	sc, err := s.acquire(time.Now().Add(time.Second), true)
	if err != nil {
		t.Fatal(err)
	}
	s.release(sc, false)
	if dials != 2 {
		t.Fatalf("dials = %d, want 2", dials)
	}
}

func TestStreamClientDialFailureFreesSlot(t *testing.T) {
	dialErr := errors.New("refused")
	s := newStreamClient(func(time.Time) (net.Conn, error) { return nil, dialErr })
	s.maxConns = 1
	for range 3 {
		if _, err := s.acquire(time.Now().Add(20*time.Millisecond), false); !errors.Is(err, dialErr) {
			t.Fatalf("acquire = %v, want the dial error", err)
		}
	}
}

func TestStreamClientDropsConnectionsIdleTooLong(t *testing.T) {
	var dials int
	s := newPipeStreamClient(t, &dials)
	s.maxIdleAge = 10 * time.Millisecond
	sc, err := s.acquire(time.Time{}, false)
	if err != nil {
		t.Fatal(err)
	}
	s.release(sc, true)
	time.Sleep(20 * time.Millisecond)
	next, err := s.acquire(time.Now().Add(time.Second), false)
	if err != nil {
		t.Fatal(err)
	}
	if next == sc || dials != 2 {
		t.Fatalf("reused a connection idle past maxIdleAge (dials = %d)", dials)
	}
	s.release(next, true)
	s.Close()
	if s.open != 0 {
		t.Fatalf("%d connections counted open after Close", s.open)
	}
}

func TestStreamClientReusesReleasedConnectionWhileDialsAreFull(t *testing.T) {
	t.Run("normal", func(t *testing.T) { testReusesReleasedConnectionWhileDialsAreFull(t, false) })
	t.Run("stale-retry", func(t *testing.T) { testReusesReleasedConnectionWhileDialsAreFull(t, true) })
}

func testReusesReleasedConnectionWhileDialsAreFull(t *testing.T, fresh bool) {
	t.Helper()
	releaseDials := make(chan struct{})
	var attempts atomic.Int32
	var dials sync.WaitGroup
	finished := errors.New("end of test")
	s := newStreamClient(func(time.Time) (net.Conn, error) {
		if attempts.Add(1) == 1 {
			a, b := net.Pipe()
			t.Cleanup(func() { _ = b.Close() })
			return a, nil
		}
		<-releaseDials
		return nil, finished
	})
	t.Cleanup(s.Close)
	defer func() {
		close(releaseDials)
		dials.Wait()
	}()
	held, err := s.acquire(time.Time{}, false)
	if err != nil {
		t.Fatal(err)
	}

	for range upstreamMaxConcurrentDials {
		dials.Go(func() {
			sc, err := s.acquire(time.Now().Add(5*time.Second), false)
			if sc != nil {
				s.release(sc, false)
			}
			if !errors.Is(err, finished) {
				t.Errorf("dial finished with %v, want %v", err, finished)
			}
		})
	}
	waitFor(t, "all per-pool dial slots to be taken", func() bool {
		return attempts.Load() == upstreamMaxConcurrentDials+1
	})
	type result struct {
		sc  *streamConn
		err error
	}
	got := make(chan result, 1)
	dials.Go(func() {
		sc, err := s.acquire(time.Now().Add(5*time.Second), fresh)
		got <- result{sc, err}
	})
	waitFor(t, "the spare request to queue for either an idle connection or a dial", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.waiters) == 1
	})
	s.release(held, true)
	select {
	case r := <-got:
		if r.err != nil || r.sc != held || !r.sc.reused {
			t.Fatalf("got %p, %v; want released connection %p", r.sc, r.err, held)
		}
		s.release(r.sc, false)
	case <-time.After(time.Second):
		t.Fatal("request waited for a new dial instead of reusing the released connection")
	}
	if n := attempts.Load(); n != upstreamMaxConcurrentDials+1 {
		t.Fatalf("started %d dials, want %d", n, upstreamMaxConcurrentDials+1)
	}
}

func TestStreamClientAdaptivePoolReusesBeforeGrowing(t *testing.T) {
	var dials int
	s := newPipeStreamClient(t, &dials)
	s.maxConns = 4
	s.initialConns, s.softConns, s.growAfter = 1, 1, 500*time.Millisecond
	held, err := s.acquire(time.Time{}, false)
	if err != nil {
		t.Fatal(err)
	}
	next := make(chan *streamConn, 1)
	go func() {
		c, _ := s.acquire(time.Now().Add(3*time.Second), false)
		next <- c
	}()
	waitFor(t, "a request waiting for adaptive pool reuse", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.waiters) == 1
	})
	s.release(held, true)
	select {
	case got := <-next:
		if got != held {
			t.Fatal("pool opened a new socket instead of reusing the released one")
		}
		s.release(got, false)
	case <-time.After(time.Second):
		t.Fatal("waiting request did not reuse a released connection")
	}
	if dials != 1 {
		t.Fatalf("dials=%d, want one", dials)
	}
}

func TestStreamClientAdaptivePoolGrowsWhenConnectionsStayBusy(t *testing.T) {
	var dials int
	s := newPipeStreamClient(t, &dials)
	s.maxConns = 4
	s.initialConns, s.softConns, s.growAfter = 1, 1, 10*time.Millisecond
	held, err := s.acquire(time.Time{}, false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.release(held, false)
	other, err := s.acquire(time.Now().Add(time.Second), false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.release(other, false)
	if dials != 2 || other == held {
		t.Fatalf("pool did not grow when the first connection remained busy: dials=%d", dials)
	}
}
