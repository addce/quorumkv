package main

import (
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// link is one direction of the network between two servers: everything that server "from" sends
// to server "to" goes through it. When it is cut, nothing arrives any more.
type link struct {
	listener net.Listener
	target   string
	mu       sync.Mutex
	cut      bool
	open     map[net.Conn]bool
}

func newLink(target string) *link {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	k := &link{listener: l, target: target, open: map[net.Conn]bool{}}
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			go k.forward(in)
		}
	}()
	return k
}

func (k *link) forward(in net.Conn) {
	defer in.Close()
	k.mu.Lock()
	cut := k.cut
	if !cut {
		k.open[in] = true
	}
	k.mu.Unlock()
	if cut {
		// Sometimes a broken network says so at once. Sometimes it just never answers.
		if rand.IntN(2) == 0 {
			io.Copy(io.Discard, in)
		}
		return
	}
	defer func() {
		k.mu.Lock()
		delete(k.open, in)
		k.mu.Unlock()
	}()
	out, err := net.Dial("tcp", k.target)
	if err != nil {
		return
	}
	defer out.Close()
	go func() {
		io.Copy(in, out)
		in.Close()
	}()
	io.Copy(out, in)
}

func (k *link) set(cut bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.cut = cut
	if cut {
		for conn := range k.open {
			conn.Close()
		}
	}
}

// cluster runs real server processes, connected by links that can be cut.
type cluster struct {
	binary, dir string
	addrs       []string
	links       map[[2]int]*link // from, to
	processes   []*process       // nil if the server is down
	kills, cuts int

	snapshotBytes int
}

type process struct {
	cmd    *exec.Cmd
	killed bool
	ended  chan struct{}
}

func newCluster(binary, dir string, size, snapshotBytes int) *cluster {
	c := &cluster{
		binary: binary, dir: dir, links: map[[2]int]*link{}, processes: make([]*process, size), snapshotBytes: snapshotBytes,
	}
	for range size {
		l, err := net.Listen("tcp", "127.0.0.1:0") // finds a free port
		check(err)
		c.addrs = append(c.addrs, l.Addr().String())
		l.Close()
	}
	for from := range size {
		for to := range size {
			if from != to {
				c.links[[2]int{from, to}] = newLink(c.addrs[to])
			}
		}
	}
	for i := range size {
		c.start(i)
	}
	return c
}

func (c *cluster) logPath(i int) string {
	return filepath.Join(c.dir, fmt.Sprintf("server%d.log", i+1))
}

func (c *cluster) start(i int) {
	// Each server gets the real address only for itself. For the others it gets the links.
	list := make([]string, len(c.addrs))
	for j := range list {
		if j == i {
			list[j] = c.addrs[j]
		} else {
			list[j] = c.links[[2]int{i, j}].listener.Addr().String()
		}
	}
	output, err := os.OpenFile(c.logPath(i), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	check(err)
	defer output.Close()
	cmd := exec.Command(c.binary, "-id", fmt.Sprint(i+1), "-cluster", strings.Join(list, ","),
		"-data", filepath.Join(c.dir, fmt.Sprint("data", i+1)), "-snapshot-bytes", fmt.Sprint(c.snapshotBytes))
	cmd.Stdout, cmd.Stderr = output, output
	check(cmd.Start())
	p := &process{cmd: cmd, ended: make(chan struct{})}
	c.processes[i] = p
	go func() {
		cmd.Wait()
		close(p.ended)
	}()
}

// snapshots counts how often a server was so far behind that it got a snapshot from the leader.
func (c *cluster) snapshots() int {
	count := 0
	for i := range c.addrs {
		output, err := os.ReadFile(c.logPath(i))
		check(err)
		count += strings.Count(string(output), "got a snapshot")
	}
	return count
}

func (c *cluster) kill(i int) {
	p := c.processes[i]
	c.mustRun(i)
	p.cmd.Process.Kill()
	<-p.ended
	c.processes[i] = nil
}

// mustRun stops the test if a server ended that nobody killed.
func (c *cluster) mustRun(i int) {
	select {
	case <-c.processes[i].ended:
		output, _ := os.ReadFile(c.logPath(i))
		log.Fatalf("server %d ended by itself. Its log ends with:\n%s", i+1, output[max(0, len(output)-3000):])
	default:
	}
}

// breakSomething causes one random failure, or repairs one.
func (c *cluster) breakSomething() {
	i := rand.IntN(len(c.addrs))
	switch rand.IntN(6) {
	case 0, 1: // kill or restart one server
		if c.processes[i] != nil {
			c.kill(i)
			c.kills++
		} else {
			c.start(i)
		}
	case 2: // cut one server off
		for pair, link := range c.links {
			if pair[0] == i || pair[1] == i {
				link.set(true)
			}
		}
		c.cuts++
	case 3: // cut only one direction between two servers
		j := (i + 1 + rand.IntN(len(c.addrs)-1)) % len(c.addrs)
		c.links[[2]int{i, j}].set(true)
		c.cuts++
	default:
		c.repair()
	}
}

func (c *cluster) repair() {
	for _, link := range c.links {
		link.set(false)
	}
	for i, p := range c.processes {
		if p == nil {
			c.start(i)
		} else {
			c.mustRun(i)
		}
	}
}

func (c *cluster) stop() {
	for i, p := range c.processes {
		if p != nil {
			c.kill(i)
		}
	}
	for _, link := range c.links {
		link.listener.Close()
	}
	time.Sleep(10 * time.Millisecond)
}
