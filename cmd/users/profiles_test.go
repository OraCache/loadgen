package main

import (
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
)

func TestRejectInvalidEditsBeforeStorage(t *testing.T) {
	s := server{service: service{locks: make([]sync.RWMutex, 3)}}
	for _, tc := range []struct {
		id, actor, body string
		status          int
	}{
		{"1", "2", `{"bio":"bad"}`, 403}, {"0", "0", `{}`, 404}, {"1", "1", `{"bio":null}`, 400}, {"1", "1", `{"bio":"x"}{}`, 400},
	} {
		r := httptest.NewRequest("PUT", "/users/"+tc.id, strings.NewReader(tc.body))
		r.SetPathValue("id", tc.id)
		r.Header.Set("X-User-ID", tc.actor)
		w := httptest.NewRecorder()
		s.handleProfile(w, r)
		if w.Code != tc.status {
			t.Errorf("%+v: %d", tc, w.Code)
		}
	}
}

type memoryCache struct {
	pb.CacheGatewayClient
	values     map[string][]byte
	gets, puts int
	fail       bool
}

func (c *memoryCache) Get(_ context.Context, r *pb.GetRequest, _ ...grpc.CallOption) (*pb.GetResponse, error) {
	c.gets++
	if data, ok := c.values[r.Key]; ok {
		return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Data: data}, nil
	}
	return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_MISS}, nil
}
func (c *memoryCache) Put(_ context.Context, r *pb.PutRequest, _ ...grpc.CallOption) (*pb.PutResponse, error) {
	c.puts++
	if c.fail {
		return nil, errors.New("offline")
	}
	c.values[r.Key] = r.Data
	return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK}, nil
}
func TestProfiles(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx := t.Context()
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	c := &memoryCache{values: map[string][]byte{}}
	s := server{service: service{db: db, cache: c, locks: make([]sync.RWMutex, 4), epoch: make([]uint64, 4)}}
	read := func(bio string) {
		t.Helper()
		p, err := s.read(ctx, 1)
		if err != nil || p.Bio != bio {
			t.Fatalf("want %q got %+v err=%v", bio, p, err)
		}
	}
	update := func(bio string) {
		t.Helper()
		p, err := s.update(ctx, 1, bio)
		if err != nil || p.Bio != bio {
			t.Fatalf("update %+v %v", p, err)
		}
	}
	if err = s.reset(ctx, false); err != nil {
		t.Fatal(err)
	}
	update("before")
	read("before")
	if c.gets+c.puts != 0 {
		t.Fatal("cache used in direct mode")
	}
	if err = s.reset(ctx, true); err != nil {
		t.Fatal(err)
	}
	read("hello")
	read("hello")
	if c.gets != 2 || c.puts != 1 {
		t.Fatal("expected one fill and one hit")
	}
	oldKey := s.key(1)
	update("after")
	if s.key(1) == oldKey {
		t.Fatal("a delayed fill could replace the updated profile")
	}
	read("after")
	c.fail = true
	update("durable")
	c.fail = false
	read("durable")
	if err = s.reset(ctx, true); err != nil {
		t.Fatal(err)
	}
	read("hello")
}
