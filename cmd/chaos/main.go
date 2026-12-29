// Command chaos attacks a cluster and checks every single answer:
//
//	go run ./cmd/chaos -rounds 20
//
// It starts three real servers. While clients read and write, it kills servers without warning
// and cuts the network between them, also in one direction only. Then it looks for an answer that
// a correct store could not have given: a lost write, an old value, or a read that goes back.
package main

import (
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"

	kv "github.com/addce/quorumkv/internal/check"
)

func main() {
	rounds := flag.Int("rounds", 20, "how many times to start from scratch")
	seconds := flag.Int("seconds", 5, "how long to attack in each round")
	clients := flag.Int("clients", 10, "clients at the same time")
	size := flag.Int("servers", 3, "servers in the cluster")
	snapshotBytes := flag.Int("snapshot-bytes", 20_000, "log size that triggers a snapshot; small, so that it happens often")
	flag.Parse()

	temp, err := os.MkdirTemp("", "chaos")
	check(err)
	defer os.RemoveAll(temp)
	binary := filepath.Join(temp, "server")
	build := exec.Command("go", "build", "-o", binary, "./cmd/server")
	build.Stderr = os.Stderr
	check(build.Run())

	kills, cuts, snapshots, operations, undecided := 0, 0, 0, 0, 0
	for round := 1; round <= *rounds; round++ {
		dir := filepath.Join(temp, fmt.Sprint("round", round))
		check(os.Mkdir(dir, 0o755))
		c := newCluster(binary, dir, *size, *snapshotBytes)
		h := attack(c, *clients, time.Duration(*seconds)*time.Second)
		c.stop()

		result, info := porcupine.CheckOperationsVerbose(kv.Model, h.operations, 2*time.Minute)
		fmt.Printf("round %2d: %2d servers killed, %2d network cuts, %2d snapshots sent, %5d operations (%d without an answer): %s\n",
			round, c.kills, c.cuts, c.snapshots(), len(h.operations), h.unknown, result)
		kills, cuts, snapshots, operations = kills+c.kills, cuts+c.cuts, snapshots+c.snapshots(), operations+len(h.operations)
		switch result {
		case porcupine.Illegal:
			const picture = "chaos-failure.html"
			check(porcupine.VisualizePath(kv.Model, info, picture))
			fmt.Printf("\nWRONG ANSWERS. Open %s in a browser to see them.\n", picture)
			os.RemoveAll(temp)
			os.Exit(1)
		case porcupine.Unknown:
			undecided++ // too many possible orders to try all of them in time
		}
	}
	fmt.Printf("\n%d servers killed, %d network cuts, %d snapshots sent to servers that were behind\n", kills, cuts, snapshots)
	fmt.Printf("%d operations checked, 0 wrong answers\n", operations)
	if undecided > 0 {
		fmt.Printf("%d of %d rounds took too long to check, so they prove nothing\n", undecided, *rounds)
	}
}

// attack lets clients work while things break, repairs everything, and reads all keys at the end.
func attack(c *cluster, clients int, duration time.Duration) *history {
	h := &history{started: time.Now()}
	// New keys appear every second, and each is used for up to two seconds. Otherwise the many
	// operations on one key, some without an answer, would have too many possible orders to check.
	window := func() int64 { return h.now() / int64(time.Second) }
	keyNow := func() string { return fmt.Sprintf("time%d-key%d", max(0, window()-rand.Int64N(2)), rand.IntN(4)) }

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for id := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			client(id, id%2 == 1, c.addrs, h, keyNow, stop)
		}()
	}
	time.Sleep(500 * time.Millisecond) // let them elect a leader first
	for time.Since(h.started) < duration {
		c.breakSomething()
		time.Sleep(time.Duration(50+rand.IntN(350)) * time.Millisecond)
	}
	c.repair()
	time.Sleep(500 * time.Millisecond)
	close(stop)
	wg.Wait()

	for w := range window() + 1 {
		for k := range 4 {
			in := kv.Input{Kind: kv.Get, Key: fmt.Sprintf("time%d-key%d", w, k)}
			for i := 0; ; i++ {
				call := h.now()
				if out, done := send(c.addrs[i%len(c.addrs)], in); done {
					h.add(clients, in, call, out)
					break
				}
				if i > 2000 {
					log.Fatal("the cluster does not work again 10 seconds after everything was repaired")
				}
				time.Sleep(5 * time.Millisecond)
			}
		}
	}
	return h
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
