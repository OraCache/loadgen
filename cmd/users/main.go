package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"flag"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type server struct {
	phase sync.RWMutex
	service
}

func main() {
	shards := flag.Int("batch-shards", 0, "static partitions for BatchGet and BatchPut; zero disables batching")
	n := flag.Int("users", 10000, "number of demo profiles")
	addr := flag.String("gateway", "api-gateway:28080", "OraCache Gateway")
	probe := flag.Bool("health", false, "check the local HTTP server")
	flag.Parse()
	if *probe {
		resp, err := (&http.Client{Timeout: time.Second}).Get("http://127.0.0.1:8080/health")
		if err != nil || resp.StatusCode != 200 {
			os.Exit(1)
		}
		resp.Body.Close()
		return
	}
	if *shards < 0 || *shards > 128 {
		log.Fatal("invalid batch-shards")
	}
	if *n < 2 || *n > 1000000 {
		log.Fatal("users must be 2..1000000")
	}
	ctx := context.Background()
	dsn := os.Getenv("DEMO_DATABASE_URL")
	if dsn == "" {
		log.Fatal("DEMO_DATABASE_URL is required")
	}
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	s := &server{service: service{db: db, cache: batchRPCs(pb.NewCacheGatewayClient(conn), *shards), locks: make([]sync.RWMutex, *n+1), epoch: make([]uint64, *n+1)}}
	if err = s.reset(ctx, false); err != nil {
		log.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /users/{id}", s.handleProfile)
	mux.HandleFunc("PUT /users/{id}", s.handleProfile)
	mux.HandleFunc("POST /mode/{mode}", s.mode)
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	srv := http.Server{Addr: ":8080", Handler: mux, ReadTimeout: 5 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second}
	srv.Protocols = new(http.Protocols)
	srv.Protocols.SetHTTP1(true)
	srv.Protocols.SetUnencryptedHTTP2(true)
	log.Fatal(srv.ListenAndServe())
}

func (s *server) mode(w http.ResponseWriter, r *http.Request) {
	mode := r.PathValue("mode")
	if mode != "cache" && mode != "direct" {
		http.Error(w, "unknown mode", 400)
		return
	}
	s.phase.Lock()
	defer s.phase.Unlock()
	if err := s.reset(r.Context(), mode == "cache"); err != nil {
		log.Print(err)
		http.Error(w, "reset failed", 500)
		return
	}
	log.Printf("mode=%s users=%d", mode, len(s.locks)-1)
	w.WriteHeader(http.StatusNoContent)
}

// Only the disposable demo table is reset. A fresh prefix starts each cache run cold.
func (s *server) reset(ctx context.Context, enabled bool) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS demo_profiles(id integer PRIMARY KEY,name text NOT NULL,bio text NOT NULL); TRUNCATE demo_profiles`)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO demo_profiles SELECT i,'user-'||i,'hello' FROM generate_series(1,$1::int) i`, len(s.locks)-1)
	if err != nil {
		return err
	}
	if err = tx.Commit(ctx); err != nil {
		return err
	}
	s.prefix = rand.Text()
	s.cacheEnabled = enabled
	return nil
}

func (s *server) handleProfile(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	s.phase.RLock()
	defer s.phase.RUnlock()
	op := "read"
	if r.Method == http.MethodPut {
		op = "write"
	}
	ok := false
	defer func() { s.observe("http", op, start, !ok) }()
	id, err := strconv.Atoi(r.PathValue("id"))
	if err != nil || id < 1 || id >= len(s.locks) {
		http.Error(w, "unknown profile", 404)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	var p profile
	if op == "write" {
		if r.Header.Get("X-User-ID") != strconv.Itoa(id) {
			http.Error(w, "edit your own profile", 403)
			return
		}
		var body struct {
			Bio *string `json:"bio"`
		}
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		dec.DisallowUnknownFields()
		if dec.Decode(&body) != nil || body.Bio == nil || dec.Decode(new(any)) != io.EOF {
			http.Error(w, "expected a bio string", 400)
			return
		}
		p, err = s.update(ctx, id, *body.Bio)
	} else {
		p, err = s.read(ctx, id)
	}
	if err != nil {
		http.Error(w, "database unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	ok = json.NewEncoder(w).Encode(p) == nil
}
