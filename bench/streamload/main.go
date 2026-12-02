// streamload drives the gateway's streaming routes, which wrk cannot:
//
//	-mode ws:  N WebSocket connections each send a binary StringValue frame
//	           and wait for its echo, back to back; reports frames/s and
//	           round-trip percentiles.
//	-mode sse: N clients each open the SSE feed, read every event, and
//	           repeat; reports streams/s, events/s, time to first event and
//	           time to the end of the stream.
//
// It prints one line, `STREAM {json}`, for bench/compare/stream.sh.
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/fasthttp/websocket"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type result struct {
	Mode       string  `json:"mode"`
	Conns      int     `json:"conns"`
	Seconds    float64 `json:"seconds"`
	Operations int     `json:"operations"`
	Events     int     `json:"events"`
	Errors     int     `json:"errors"`
	FirstError string  `json:"first_error,omitempty"`
	P50Us      int64   `json:"p50_us"`
	P99Us      int64   `json:"p99_us"`
	P999Us     int64   `json:"p999_us"`
	FirstP50Us int64   `json:"first_event_p50_us,omitempty"`
	FirstP99Us int64   `json:"first_event_p99_us,omitempty"`
}

type worker struct {
	ops, events, errors int
	firstError          string
	latency, first      []int64
}

func (w *worker) fail(err error) {
	w.errors++
	if w.firstError == "" {
		w.firstError = err.Error()
	}
}

func main() {
	mode := flag.String("mode", "ws", "ws or sse")
	url := flag.String("url", "", "stream URL")
	conns := flag.Int("conns", 64, "concurrent connections")
	duration := flag.Duration("duration", 10*time.Second, "measurement time")
	size := flag.Int("size", 64, "ws frame payload bytes")
	events := flag.Int("events", 0, "sse events each stream must deliver (0: any)")
	flag.Parse()
	if *url == "" {
		log.Fatal("-url is required")
	}
	run := map[string]func(*worker, string, time.Time, int){"ws": runWS, "sse": func(w *worker, url string, deadline time.Time, _ int) {
		runSSE(w, url, deadline, *events)
	}}[*mode]
	if run == nil {
		log.Fatalf("unknown -mode %q", *mode)
	}
	workers := make([]*worker, *conns)
	var wg sync.WaitGroup
	start := time.Now()
	deadline := start.Add(*duration)
	for i := range workers {
		workers[i] = &worker{}
		wg.Add(1)
		go func(w *worker) { defer wg.Done(); run(w, *url, deadline, *size) }(workers[i])
	}
	wg.Wait()
	out := summarize(*mode, workers, time.Since(start))
	line, _ := json.Marshal(out)
	fmt.Printf("STREAM %s\n", line)
	if out.Operations == 0 {
		os.Exit(1)
	}
}

func runWS(w *worker, url string, deadline time.Time, size int) {
	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		w.fail(err)
		return
	}
	defer conn.Close()
	frame, _ := proto.Marshal(&wrapperspb.StringValue{Value: strings.Repeat("x", size)})
	for time.Now().Before(deadline) {
		sent := time.Now()
		if err := conn.WriteMessage(websocket.BinaryMessage, frame); err != nil {
			w.fail(err)
			return
		}
		if _, _, err := conn.ReadMessage(); err != nil {
			w.fail(err)
			return
		}
		w.latency = append(w.latency, time.Since(sent).Microseconds())
		w.ops++
		w.events++
	}
	_ = conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
}

var sseClient = &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 4096}}

// runSSE reads streams back to back. A stream fails if it errors, delivers
// no events, or delivers a number other than want (when want > 0). After a
// failure the worker pauses briefly so a broken gateway is not hammered in a
// hot loop.
func runSSE(w *worker, url string, deadline time.Time, want int) {
	fail := func(err error) {
		w.fail(err)
		time.Sleep(10 * time.Millisecond)
	}
	for time.Now().Before(deadline) {
		start := time.Now()
		resp, err := sseClient.Get(url)
		if err != nil {
			fail(err)
			continue
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			fail(fmt.Errorf("status %d", resp.StatusCode))
			continue
		}
		events := 0
		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
			if strings.HasPrefix(scanner.Text(), "data:") {
				if events == 0 {
					w.first = append(w.first, time.Since(start).Microseconds())
				}
				events++
			}
		}
		err = scanner.Err()
		resp.Body.Close()
		if err != nil || events == 0 || (want > 0 && events != want) {
			fail(fmt.Errorf("stream ended after %d events: %v", events, err))
			continue
		}
		w.latency = append(w.latency, time.Since(start).Microseconds())
		w.ops++
		w.events += events
	}
}

func summarize(mode string, workers []*worker, elapsed time.Duration) result {
	out := result{Mode: mode, Conns: len(workers), Seconds: elapsed.Seconds()}
	var latency, first []int64
	for _, w := range workers {
		out.Operations += w.ops
		out.Events += w.events
		out.Errors += w.errors
		if out.FirstError == "" {
			out.FirstError = w.firstError
		}
		latency = append(latency, w.latency...)
		first = append(first, w.first...)
	}
	out.P50Us, out.P99Us, out.P999Us = percentile(latency, 50), percentile(latency, 99), percentile(latency, 99.9)
	out.FirstP50Us, out.FirstP99Us = percentile(first, 50), percentile(first, 99)
	return out
}

func percentile(values []int64, p float64) int64 {
	if len(values) == 0 {
		return 0
	}
	slices.Sort(values)
	return values[min(len(values)-1, int(float64(len(values))*p/100))]
}
