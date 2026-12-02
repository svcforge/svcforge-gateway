package gateway

import (
	"errors"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
)

func pipelineDo(t *testing.T, client *pipelineClient, url string) error {
	t.Helper()
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.Header.SetMethod(http.MethodGet)
	req.SetRequestURI(url)
	var resp fasthttp.Response
	return client.Do(req, &resp, time.Second)
}

func TestPipelineClientBacksOffAfterDialFailure(t *testing.T) {
	// With the upstream down, every request used to dial, one at a time
	// under the client lock: 8.5k requests/s against 78k-160k for other
	// gateways. After a failed dial, requests fail at once with that error
	// until the backoff ends, and only then does one dial again.
	client := newPipelineClient("127.0.0.1:1")
	client.dialBackoff = time.Hour
	refused := errors.New("connection refused")
	var dials atomic.Int32
	client.dialFunc = func() (net.Conn, error) {
		dials.Add(1)
		return nil, refused
	}

	var wg sync.WaitGroup
	for range 200 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := pipelineDo(t, client, "http://upstream/"); !errors.Is(err, refused) {
				t.Errorf("err = %v, want the dial error", err)
			}
		}()
	}
	wg.Wait()
	if got := dials.Load(); got != 1 {
		t.Fatalf("%d dials for 200 requests during the backoff, want 1", got)
	}
}

func TestPipelineClientDialsAgainAfterBackoff(t *testing.T) {
	upstream := startScriptedUpstream(t)
	client := newPipelineClient(upstream)
	client.dialBackoff = 30 * time.Millisecond
	client.stallAfter = time.Hour
	t.Cleanup(client.Close)
	var down atomic.Bool
	down.Store(true)
	var dials atomic.Int32
	client.dialFunc = func() (net.Conn, error) {
		dials.Add(1)
		if down.Load() {
			return nil, errors.New("connection refused")
		}
		return net.Dial("tcp", upstream)
	}
	url := "http://" + upstream + "/"

	if err := pipelineDo(t, client, url); err == nil || !strings.Contains(err.Error(), "refused") {
		t.Fatalf("err while down = %v, want connection refused", err)
	}
	down.Store(false)
	if err := pipelineDo(t, client, url); err == nil {
		t.Fatal("request inside the backoff succeeded, want the cached dial error")
	}
	time.Sleep(client.dialBackoff + 10*time.Millisecond)
	if err := pipelineDo(t, client, url); err != nil {
		t.Fatalf("after the backoff: %v", err)
	}
	if got := dials.Load(); got != 2 {
		t.Fatalf("%d dials, want 2 (one failed, one after the backoff)", got)
	}
	// A successful dial clears the failure: losing the connection later
	// dials again at once.
	for _, pc := range *client.conns.Load() {
		pc.fail(errors.New("test closes the connection"))
	}
	if err := pipelineDo(t, client, url); err != nil {
		t.Fatalf("redial after a successful dial: %v", err)
	}
}
