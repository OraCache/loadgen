package main

import (
	"context"
	"errors"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/cespare/xxhash/v2"
	"google.golang.org/grpc"
)

// Playground uses static partitions. Gateway rejects a cross-partition batch.
type batchClient struct {
	pb.CacheGatewayClient
	reads  []chan call[pb.GetRequest, pb.GetResponse]
	writes []chan call[pb.PutRequest, pb.PutResponse]
}

type call[Q, R any] struct {
	req  *Q
	done chan answer[R]
}
type answer[R any] struct {
	value *R
	err   error
}

func batchRPCs(client pb.CacheGatewayClient, n int) pb.CacheGatewayClient {
	if n == 0 {
		return client
	}
	b := &batchClient{CacheGatewayClient: client}
	for range n {
		b.reads = append(b.reads, queue(func(ctx context.Context, items []*pb.GetRequest) ([]*pb.GetResponse, error) {
			resp, err := client.BatchGet(ctx, &pb.BatchGetRequest{Items: items})
			return resp.GetItems(), err
		}))
		b.writes = append(b.writes, queue(func(ctx context.Context, items []*pb.PutRequest) ([]*pb.PutResponse, error) {
			resp, err := client.BatchPut(ctx, &pb.BatchPutRequest{Items: items})
			return resp.GetItems(), err
		}))
	}
	return b
}

func (b *batchClient) Get(ctx context.Context, r *pb.GetRequest, opts ...grpc.CallOption) (*pb.GetResponse, error) {
	if len(opts) > 0 || r.Hints != nil {
		return b.CacheGatewayClient.Get(ctx, r, opts...)
	}
	return submit(ctx, b.reads, r.Key, r)
}
func (b *batchClient) Put(ctx context.Context, r *pb.PutRequest, opts ...grpc.CallOption) (*pb.PutResponse, error) {
	if len(opts) > 0 || r.Hints != nil || r.IdempotencyKey != nil {
		return b.CacheGatewayClient.Put(ctx, r, opts...)
	}
	return submit(ctx, b.writes, r.Key, r)
}
func submit[Q, R any](ctx context.Context, queues []chan call[Q, R], key string, req *Q) (*R, error) {
	q := queues[xxhash.Sum64String(key)%uint64(len(queues))]
	item := call[Q, R]{req, make(chan answer[R], 1)}
	select {
	case q <- item:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case a := <-item.done:
		return a.value, a.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// One worker per partition and operation. Drain requests accumulated during the
// previous RPC without holding the first request for a batching timer.
func queue[Q, R any](rpc func(context.Context, []*Q) ([]*R, error)) chan call[Q, R] {
	q := make(chan call[Q, R], 512)
	go func() {
		for first := range q {
			batch := make([]call[Q, R], 1+len(q))
			batch[0] = first
			for i := 1; i < len(batch); i++ {
				batch[i] = <-q
			}
			req := make([]*Q, len(batch))
			for i, it := range batch {
				req[i] = it.req
			}
			ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
			resp, err := rpc(ctx, req)
			cancel()
			if err == nil && len(resp) != len(batch) {
				err = errors.New("invalid batch response length")
			}
			for i, it := range batch {
				a := answer[R]{err: err}
				if err == nil {
					a.value = resp[i]
				}
				it.done <- a
			}
		}
	}()
	return q
}
