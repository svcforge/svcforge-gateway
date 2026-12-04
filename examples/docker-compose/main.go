package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/svcforge/service-forge/adapters"
	"github.com/svcforge/service-forge/core/app"
	"github.com/svcforge/service-forge/core/config"
	"github.com/svcforge/service-forge/transport/grpcserver"
	"github.com/svcforge/svcforge-gateway/examples/docker-compose/catalogpb"
	"github.com/svcforge/svcforge-gateway/gateway"
	"google.golang.org/grpc"
)

type catalog struct {
	catalogpb.UnimplementedCatalogServer
}

func (catalog) GetItem(_ context.Context, req *catalogpb.GetItemRequest) (*catalogpb.GetItemResponse, error) {
	return &catalogpb.GetItemResponse{Id: req.GetId(), Name: "demo-" + req.GetId()}, nil
}

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: demo gateway|catalog|mock-http")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	mode := os.Args[1]
	if mode == "mock-http" {
		if err := mockHTTP(ctx); err != nil {
			log.Fatal(err)
		}
		return
	}
	if mode != "gateway" && mode != "catalog" {
		log.Fatalf("unknown mode %q", mode)
	}
	bundle, err := config.Load[struct{}](config.LoadOptions{ConfigDir: "config/" + mode})
	if err != nil {
		log.Fatal(err)
	}
	mods, err := adapters.DefaultCatalog().Build(bundle.Core.Runtime.Components)
	if err != nil {
		log.Fatal(err)
	}
	if mode == "gateway" {
		mods = append(mods, gateway.New())
	} else {
		mods = append(mods, grpcserver.NewModule(func(s *grpc.Server) {
			catalogpb.RegisterCatalogServer(s, catalog{})
		}))
	}
	if err := app.New(bundle.Core, app.WithModules(mods...)).Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func mockHTTP(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
		var req struct {
			Stream bool `json:"stream"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "expected a JSON body", http.StatusBadRequest)
			return
		}
		if !req.Stream {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintln(w, `{"message":"mock-json"}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		_, _ = fmt.Fprint(w, "data: {\"message\":\"mock-first\"}\n\n")
		if err := http.NewResponseController(w).Flush(); err != nil {
			return
		}
		timer := time.NewTimer(3 * time.Second)
		defer timer.Stop()
		select {
		case <-r.Context().Done():
		case <-timer.C:
			_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
		}
	})
	server := &http.Server{Addr: ":8081", Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	err := server.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
