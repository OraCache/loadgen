package main

import (
	"context"
	"fmt"
	"sync"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/cespare/xxhash/v2"
	"google.golang.org/grpc"
)

type echoBatch struct{ pb.CacheGatewayClient }

func (e echoBatch) BatchGet(_ context.Context, r *pb.BatchGetRequest, _ ...grpc.CallOption) (*pb.BatchGetResponse, error) {
	out := &pb.BatchGetResponse{}
	for _, item := range r.Items {
		if xxhash.Sum64String(item.Key)%2 != xxhash.Sum64String(r.Items[0].Key)%2 {
			return nil, fmt.Errorf("mixed shards")
		}
		out.Items = append(out.Items, &pb.GetResponse{Data: []byte(item.Key)})
	}
	return out, nil
}
func TestBatchReadRouting(t *testing.T) {
	b := batchRPCs(echoBatch{}, 2).(*batchClient)
	defer func() {
		for _, q := range b.writes {
			close(q)
		}
		for _, q := range b.reads {
			close(q)
		}
	}()
	var wg sync.WaitGroup
	for i := range 200 {
		wg.Go(func() {
			key := fmt.Sprint(i)
			r, err := b.Get(t.Context(), &pb.GetRequest{Key: key})
			if err != nil || string(r.GetData()) != key {
				t.Errorf("%s: %v %v", key, r, err)
			}
		})
	}
	wg.Wait()
}
