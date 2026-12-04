package gateway

import (
	"errors"
	"net"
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
