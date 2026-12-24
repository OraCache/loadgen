package main

import (
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type config struct {
	h2                             bool
	url, mode, distribution        string
	users, reads, writes, inflight int
	seed                           uint64
	phase                          time.Duration
}

func main() {
	var c config
	flag.BoolVar(&c.h2, "h2c", false, "multiplex requests over cleartext HTTP/2 on the demo network")
	flag.StringVar(&c.url, "url", "http://users:8080", "users service URL")
	flag.StringVar(&c.mode, "mode", "both", "both (alternate), direct or cache (continuous)")
	flag.StringVar(&c.distribution, "distribution", "zipf", "profile popularity: zipf or uniform")
	flag.IntVar(&c.users, "users", 10000, "number of profiles")
	flag.IntVar(&c.reads, "reads", 10000, "GET/s")
	flag.IntVar(&c.writes, "writes", 500, "PUT/s")
	flag.Uint64Var(&c.seed, "seed", 42, "workload seed")
	flag.DurationVar(&c.phase, "phase", 2*time.Minute, "duration per mode in both, whole milliseconds")
	flag.IntVar(&c.inflight, "inflight", 4096, "maximum concurrent requests; excess is dropped")
	flag.Parse()
	c.url = strings.TrimRight(c.url, "/")
	u, err := url.Parse(c.url)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery {
		log.Fatal("invalid -url")
	}
	if flag.NArg() != 0 || c.users < 2 || c.users > 1000000 || c.inflight < 1 || c.inflight > 65536 ||
		c.reads < 0 || c.reads > 1e6 || c.writes < 0 || c.writes > 1e6 || c.reads+c.writes == 0 ||
		c.phase <= 0 || c.phase%time.Millisecond != 0 ||
		(c.mode != "both" && c.mode != "cache" && c.mode != "direct") ||
		(c.distribution != "zipf" && c.distribution != "uniform") {
		log.Fatal("invalid workload; see -help")
	}
	m := newMetrics(c)
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{}))
	srv := http.Server{Addr: ":9091", Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { log.Fatal(srv.ListenAndServe()) }()
	modes := []string{c.mode}
	if c.mode == "both" {
		modes = []string{"direct", "cache"}
	}
	for {
		for _, mode := range modes {
			if err := c.runPhase(mode, m); err != nil {
				log.Fatal(err)
			}
		}
	}
}

type metrics struct {
	registry *prometheus.Registry
	requests *prometheus.CounterVec
	active   *prometheus.GaugeVec
}

func newMetrics(c config) metrics {
	m := metrics{
		registry: prometheus.NewRegistry(),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "social_requests_total", Help: "Scheduled requests by outcome.",
		}, []string{"mode", "op", "result"}),
		active: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "social_active", Help: "Mode currently serving load.",
		}, []string{"mode"}),
	}
	target := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "social_target_rps", Help: "Scheduled requests per second."}, []string{"op"})
	m.registry.MustRegister(m.requests, m.active, target)
	for op, rate := range map[string]int{"read": c.reads, "write": c.writes} {
		target.WithLabelValues(op).Set(float64(rate))
		for _, mode := range []string{"direct", "cache"} {
			m.active.WithLabelValues(mode)
			for _, result := range []string{"ok", "error", "dropped"} {
				m.requests.WithLabelValues(mode, op, result)
			}
		}
	}
	return m
}

type operation struct {
	id, actor int
	body      string
}

func (c config) planner() func(bool) operation {
	rng := rand.New(rand.NewPCG(c.seed, 0))
	zipf := rand.NewZipf(rng, 1.1, 1, uint64(c.users-1))
	seq := 0
	return func(write bool) operation {
		var id int
		if !write && c.distribution == "zipf" {
			id = int(zipf.Uint64()) + 1
		} else {
			id = rng.IntN(c.users) + 1
		}
		if write {
			seq++
			return operation{id, id, fmt.Sprintf(`{"bio":"update %d"}`, seq)}
		}
		actor := rng.IntN(c.users-1) + 1
		if actor >= id {
			actor++
		}
		return operation{id, actor, ""}
	}
}

func (o operation) send(client *http.Client, base string) string {
	method := http.MethodGet
	if o.body != "" {
		method = http.MethodPut
	}
	req, err := http.NewRequest(method, base+"/users/"+strconv.Itoa(o.id), strings.NewReader(o.body))
	if err != nil {
		return "error"
	}
	req.Header.Set("X-User-ID", strconv.Itoa(o.actor))
	if o.body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		return "error"
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil || resp.StatusCode != http.StatusOK {
		return "error"
	}
	return "ok"
}

func (c config) runPhase(mode string, m metrics) error {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if c.h2 {
		tr.Protocols = new(http.Protocols)
		tr.Protocols.SetUnencryptedHTTP2(true)
	}
	tr.MaxConnsPerHost = min(c.inflight, 256)
	tr.MaxIdleConnsPerHost = tr.MaxConnsPerHost
	tr.MaxIdleConns = c.inflight
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, Timeout: time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Post(c.url+"/mode/"+mode, "", nil)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("reset %s: %s", mode, resp.Status)
	}
	client.Timeout = 5 * time.Second
	active := m.active.WithLabelValues(mode)
	log.Printf("mode=%s users=%d distribution=%s seed=%d reads/s=%d writes/s=%d", mode, c.users, c.distribution, c.seed, c.reads, c.writes)
	active.Set(1)
	defer active.Set(0)
	plan := c.planner()
	slots := make(chan struct{}, c.inflight)
	var wg sync.WaitGroup
	var remainder [2]int
	start := time.Now()
	for tick := time.Millisecond; c.mode != "both" || tick <= c.phase; tick += time.Millisecond {
		due := start.Add(tick)
		time.Sleep(time.Until(due))
		for i, rate := range [2]int{c.reads, c.writes} {
			op := [2]string{"read", "write"}[i]
			remainder[i] += rate
			for ; remainder[i] >= 1000; remainder[i] -= 1000 {
				// Advance even on drops so slow responses cannot change the next phase's trace.
				o := plan(i == 1)
				if time.Since(due) <= 250*time.Millisecond && len(slots) < cap(slots) {
					slots <- struct{}{}
					wg.Go(func() {
						result := o.send(client, c.url)
						m.requests.WithLabelValues(mode, op, result).Inc()
						<-slots
					})
				} else {
					m.requests.WithLabelValues(mode, op, "dropped").Inc()
				}
			}
		}
	}
	wg.Wait()
	return nil
}
