package main

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/jackc/pgx/v5/pgxpool"
)

type profile struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
	Bio  string `json:"bio"`
}

type service struct {
	db           *pgxpool.Pool
	cache        pb.CacheGatewayClient
	cacheEnabled bool
	prefix       string
	locks        []sync.RWMutex
	epoch        []uint64
}

func (s *service) read(ctx context.Context, id int) (profile, error) {
	// Keep an old miss from refilling the cache after a concurrent edit.
	s.locks[id].RLock()
	defer s.locks[id].RUnlock()
	if s.cacheEnabled {
		if p, hit := s.lookup(ctx, id); hit {
			return p, nil
		}
	}
	var p profile
	start := time.Now()
	err := s.db.QueryRow(ctx, `SELECT id, name, bio FROM demo_profiles WHERE id=$1`, id).Scan(&p.ID, &p.Name, &p.Bio)
	s.observe("postgres", "read", start, err != nil)
	if err == nil && s.cacheEnabled {
		s.store(ctx, p)
	}
	return p, err
}

func (s *service) update(ctx context.Context, id int, bio string) (profile, error) {
	s.locks[id].Lock()
	defer s.locks[id].Unlock()
	var p profile
	start := time.Now()
	err := s.db.QueryRow(ctx, `UPDATE demo_profiles SET bio=$2 WHERE id=$1 RETURNING id,name,bio`, id, bio).Scan(&p.ID, &p.Name, &p.Bio)
	s.observe("postgres", "write", start, err != nil)
	// A timed-out fill can still land after this edit. Retire its key.
	if s.cacheEnabled {
		s.epoch[id]++
		if err == nil {
			s.store(ctx, p)
		}
	}
	return p, err
}

func (s *service) key(id int) string {
	return fmt.Sprintf("profile:%s:%d:%d", s.prefix, id, s.epoch[id])
}

func (s *service) lookup(ctx context.Context, id int) (profile, bool) {
	ctx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	start := time.Now()
	r, err := s.cache.Get(ctx, &pb.GetRequest{Key: s.key(id)})
	var p profile
	result := "error"
	if err == nil {
		switch r.Status {
		case pb.GetStatus_GET_STATUS_MISS:
			result = "miss"
		case pb.GetStatus_GET_STATUS_HIT:
			if json.Unmarshal(r.Data, &p) == nil && p.ID == id {
				result = "hit"
			}
		}
	}
	s.observe("oracache", "read", start, result == "error")
	outcomes.WithLabelValues(result).Inc()
	return p, result == "hit"
}

func (s *service) store(ctx context.Context, p profile) {
	data, _ := json.Marshal(p) // profile contains only strings and an integer.
	ctx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	start := time.Now()
	r, err := s.cache.Put(ctx, &pb.PutRequest{Key: s.key(p.ID), Data: data})
	ok := err == nil && r.GetStatus() == pb.PutStatus_PUT_STATUS_OK
	s.observe("oracache", "write", start, !ok)
}
