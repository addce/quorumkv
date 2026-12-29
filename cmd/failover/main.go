// Command failover measures how long the store cannot be written after its leader dies:
//
//	go run ./cmd/failover -rounds 20
//
// It starts three servers, kills the leader without warning, and tries to write to the other two
// until that works. Then it starts the dead server again and repeats everything.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

var addrs = []string{"localhost:8191", "localhost:8192", "localhost:8193"}

var client = &http.Client{Timeout: 500 * time.Millisecond}

func main() {
	rounds := flag.Int("rounds", 20, "how often to kill the leader")
	flag.Parse()

	temp, err := os.MkdirTemp("", "failover")
	check(err)
	defer os.RemoveAll(temp)
	binary := filepath.Join(temp, "server")
	build := exec.Command("go", "build", "-o", binary, "./cmd/server")
	build.Stderr = os.Stderr
	check(build.Run())

	servers := make([]*exec.Cmd, len(addrs))
	start := func(i int) {
		servers[i] = exec.Command(binary, "-id", fmt.Sprint(i+1), "-cluster", strings.Join(addrs, ","),
			"-data", filepath.Join(temp, fmt.Sprint("node", i+1)))
		check(servers[i].Start())
	}
	for i := range addrs {
		start(i)
	}
	defer func() {
		for _, s := range servers {
			s.Process.Kill()
			s.Wait()
		}
	}()

	var times []time.Duration
	lost := 0
	for round := 1; round <= *rounds; round++ {
		leader := waitForLeader()
		value := fmt.Sprint("round ", round)
		for !put(leader, "before", value) {
			time.Sleep(time.Millisecond)
		}

		check(servers[leader].Process.Kill())
		killed := time.Now()
		others := []int{(leader + 1) % 3, (leader + 2) % 3}
		for i := 0; !put(others[i%2], "after", value); i++ {
			time.Sleep(time.Millisecond)
		}
		took := time.Since(killed)
		times = append(times, took)
		servers[leader].Wait()

		// The last write before the crash was confirmed, so the new leader must have it.
		if got := get(others[0], "before"); got != value {
			fmt.Printf("LOST: got %q; want %q\n", got, value)
			lost++
		}
		fmt.Printf("round %2d: killed leader %d, writes work again after %4d ms\n", round, leader+1, took.Milliseconds())
		start(leader)
		time.Sleep(300 * time.Millisecond) // let it catch up
	}
	slices.Sort(times)
	fmt.Printf("\n%d leaders killed, %d confirmed writes lost\n", *rounds, lost)
	fmt.Printf("time without a leader: median %d ms, longest %d ms\n",
		times[len(times)/2].Milliseconds(), times[len(times)-1].Milliseconds())
}

func waitForLeader() int {
	for range 1000 {
		for i, addr := range addrs {
			resp, err := client.Get("http://" + addr + "/status")
			if err != nil {
				continue
			}
			var status struct{ State string }
			err = json.NewDecoder(resp.Body).Decode(&status)
			resp.Body.Close()
			if err == nil && status.State == "leader" {
				return i
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	log.Fatal("no leader after 10 seconds")
	return 0
}

func put(server int, key, value string) bool {
	req, err := http.NewRequest("PUT", "http://"+addrs[server]+"/kv/"+key, strings.NewReader(value))
	check(err)
	resp, err := client.Do(req) // follows the redirect to the leader
	if err != nil {
		return false
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode == http.StatusNoContent
}

func get(server int, key string) string {
	for range 1000 {
		if resp, err := client.Get("http://" + addrs[server] + "/kv/" + key); err == nil {
			body, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err == nil && resp.StatusCode == http.StatusOK {
				return string(body)
			}
			if err == nil && resp.StatusCode == http.StatusNotFound {
				return ""
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	log.Fatal("no answer to a read")
	return ""
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
