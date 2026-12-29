// Command crashtest kills the server again and again while clients write to it, and checks that
// no confirmed write is ever lost:  go run ./cmd/crashtest -rounds 20
//
// It kills the process, not the machine. Data that the operating system still holds in memory
// survives that, so this does not prove that fsync works. It proves that recovery works.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	addr          = "localhost:8199"
	clients       = 20
	keysPerClient = 50
)

// history is what one client knows about one of its keys. Values only go up: 1, 2, 3, ...
type history struct {
	confirmed int // the server said 204
	tried     int // the last value sent; higher than confirmed if the server died before it answered
}

var httpClient = &http.Client{
	Timeout:   5 * time.Second,
	Transport: &http.Transport{MaxIdleConnsPerHost: clients},
}

func main() {
	rounds := flag.Int("rounds", 20, "how often to kill the server")
	flag.Parse()

	temp, err := os.MkdirTemp("", "crashtest")
	check(err)
	defer os.RemoveAll(temp)
	binary := filepath.Join(temp, "server")
	build := exec.Command("go", "build", "-o", binary, "./cmd/server")
	build.Stderr = os.Stderr
	check(build.Run())

	var state [clients][keysPerClient]history
	confirmed, lost := 0, 0
	for round := 1; round <= *rounds; round++ {
		server := start(binary, filepath.Join(temp, "data"))
		lost += verify(&state) // what earlier rounds wrote must still be there

		before := confirmed
		ctx, stop := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		var counts [clients]int
		for c := range clients {
			wg.Add(1)
			go func() {
				defer wg.Done()
				counts[c] = writeUntilStopped(ctx, c, &state[c])
			}()
		}
		alive := time.Duration(100+rand.IntN(400)) * time.Millisecond
		time.Sleep(alive)
		check(server.Process.Kill()) // SIGKILL: the server gets no chance to clean up
		server.Wait()
		stop()
		wg.Wait()
		for _, n := range counts {
			confirmed += n
		}
		fmt.Printf("round %2d: killed after %3d ms, %6d confirmed writes\n", round, alive.Milliseconds(), confirmed-before)
	}
	server := start(binary, filepath.Join(temp, "data"))
	lost += verify(&state)
	server.Process.Kill()
	server.Wait()

	fmt.Printf("\n%d crashes, %d confirmed writes, %d lost\n", *rounds, confirmed, lost)
	if lost > 0 {
		os.RemoveAll(temp)
		os.Exit(1)
	}
}

func start(binary, data string) *exec.Cmd {
	// A small log limit, so that some crashes hit a snapshot.
	server := exec.Command(binary, "-addr", addr, "-data", data, "-snapshot-bytes", "300000")
	var output strings.Builder
	server.Stderr = &output
	check(server.Start())
	for range 200 {
		if resp, err := httpClient.Get("http://" + addr + "/healthz"); err == nil {
			resp.Body.Close()
			return server
		}
		time.Sleep(25 * time.Millisecond)
	}
	server.Process.Kill()
	server.Wait()
	log.Fatalf("the server did not start:\n%s", output.String())
	return nil
}

func writeUntilStopped(ctx context.Context, c int, keys *[keysPerClient]history) (confirmed int) {
	for ctx.Err() == nil {
		k := rand.IntN(keysPerClient)
		h := &keys[k]
		h.tried++
		req, err := http.NewRequest("PUT", url(c, k), strings.NewReader(strconv.Itoa(h.tried)))
		check(err)
		resp, err := httpClient.Do(req)
		if err != nil {
			return confirmed // the server is dead; this write may or may not be saved
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			log.Fatalf("PUT: %s", resp.Status)
		}
		h.confirmed = h.tried
		confirmed++
	}
	return confirmed
}

// verify reads every key and counts the ones with a wrong value.
func verify(state *[clients][keysPerClient]history) (lost int) {
	for c := range clients {
		for k := range keysPerClient {
			h := &state[c][k]
			resp, err := httpClient.Get("http://" + addr + "/kv/" + key(c, k))
			check(err)
			body, err := io.ReadAll(resp.Body)
			check(err)
			resp.Body.Close()
			got := 0
			if resp.StatusCode == http.StatusOK {
				got, err = strconv.Atoi(string(body))
				check(err)
			}
			// The last write may have been saved although nobody heard the answer. Both values are fine.
			if got != h.confirmed && got != h.tried {
				fmt.Printf("LOST: %s is %d; want %d or %d\n", key(c, k), got, h.confirmed, h.tried)
				lost++
			}
			h.confirmed, h.tried = got, got
		}
	}
	return lost
}

func key(c, k int) string { return fmt.Sprintf("client%d-key%d", c, k) }
func url(c, k int) string { return "http://" + addr + "/kv/" + key(c, k) }

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
