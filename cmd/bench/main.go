// Command bench measures a running server:
//
//	go run ./cmd/bench -clients 50 -reads 90
//
// With -etcd, it does exactly the same work with an etcd cluster, for a comparison.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

func main() {
	url := flag.String("url", "http://localhost:8100", "server to test")
	clients := flag.Int("clients", 50, "number of clients sending requests at the same time")
	seconds := flag.Int("seconds", 5, "how long to run")
	reads := flag.Int("reads", 90, "percent of requests that are reads")
	keys := flag.Int("keys", 10_000, "number of different keys")
	size := flag.Int("size", 100, "bytes per value")
	etcd := flag.String("etcd", "", "addresses of an etcd cluster to test instead, separated by commas")
	etcdConns := flag.Int("etcd-conns", 1, "connections to etcd, which all clients share; one was the fastest")
	flag.Parse()

	var send func(client int, write bool, key, value string) error
	if *etcd != "" {
		send = etcdSender(strings.Split(*etcd, ","), *etcdConns)
	} else {
		send = httpSender(*url, *clients)
	}
	value := strings.Repeat("x", *size)

	// Write every key once, so that reads always find something.
	var filling sync.WaitGroup
	for c := range *clients {
		filling.Add(1)
		go func() {
			defer filling.Done()
			for i := c; i < *keys; i += *clients {
				if err := send(c, true, fmt.Sprint("key", i), value); err != nil {
					log.Fatalf("cannot fill the server: %v\nIs it running?", err)
				}
			}
		}()
	}
	filling.Wait()

	// One goroutine per client. Each has its own slices, so they need no lock.
	type result struct {
		times  []time.Duration
		errors int
	}
	results := make([]result, *clients)
	start := time.Now()
	end := start.Add(time.Duration(*seconds) * time.Second)
	var wg sync.WaitGroup
	for c := range *clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := &results[c]
			for time.Now().Before(end) {
				write, key := rand.IntN(100) >= *reads, fmt.Sprint("key", rand.IntN(*keys))
				t := time.Now()
				if err := send(c, write, key, value); err != nil {
					r.errors++
					continue
				}
				r.times = append(r.times, time.Since(t))
			}
		}()
	}
	wg.Wait()
	took := time.Since(start)

	var all []time.Duration
	failed := 0
	for _, r := range results {
		all = append(all, r.times...)
		failed += r.errors
	}
	if len(all) == 0 {
		log.Fatal("no request succeeded")
	}
	slices.Sort(all)
	at := func(p float64) time.Duration { return all[int(p*float64(len(all)-1))].Round(time.Microsecond) }
	fmt.Printf("%d clients, %d%% reads, %d-byte values, %.1fs\n", *clients, *reads, *size, took.Seconds())
	fmt.Printf("requests/s  %.0f\n", float64(len(all))/took.Seconds())
	fmt.Printf("latency     p50 %v   p99 %v   max %v\n", at(0.50), at(0.99), at(1))
	fmt.Printf("errors      %d\n", failed)
}

// httpSender returns a function that sends one request to QuorumKV.
func httpSender(url string, clients int) func(client int, write bool, key, value string) error {
	client := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: clients}, // keep connections open between requests
	}
	// In a cluster, talk to the leader directly instead of being redirected every time.
	if resp, err := client.Get(url + "/status"); err == nil {
		var status struct {
			LeaderAddr string `json:"leader_addr"`
		}
		if json.NewDecoder(resp.Body).Decode(&status) == nil && status.LeaderAddr != "" {
			url = "http://" + status.LeaderAddr
		}
		resp.Body.Close()
	}
	return func(_ int, write bool, key, value string) error {
		method, body := "GET", ""
		if write {
			method, body = "PUT", value
		}
		req, err := http.NewRequest(method, url+"/kv/"+key, strings.NewReader(body))
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		io.Copy(io.Discard, resp.Body)
		if resp.StatusCode >= 400 {
			return fmt.Errorf("%s: %s", method, resp.Status)
		}
		return nil
	}
}
