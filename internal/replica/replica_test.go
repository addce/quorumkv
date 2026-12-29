package replica

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/addce/quorumkv/internal/raft"
)

// group runs several replicas in this process, connected by real HTTP.
type group struct {
	t       *testing.T
	dir     string
	addrs   map[int]string
	running map[int]*Replica
	servers map[int]*http.Server
}

func newGroup(t *testing.T, size int) *group {
	g := &group{t: t, dir: t.TempDir(), addrs: map[int]string{}, running: map[int]*Replica{}, servers: map[int]*http.Server{}}
	listeners := map[int]net.Listener{}
	for id := 1; id <= size; id++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[id], g.addrs[id] = l, l.Addr().String()
	}
	for id, l := range listeners {
		g.start(id, l)
	}
	t.Cleanup(func() {
		for id := range g.addrs {
			g.stop(id)
		}
	})
	return g
}

func (g *group) start(id int, l net.Listener) {
	g.t.Helper()
	if l == nil {
		var err error
		if l, err = net.Listen("tcp", g.addrs[id]); err != nil {
			g.t.Fatal(err)
		}
	}
	r, err := Open(Options{ID: id, Addrs: g.addrs, Dir: filepath.Join(g.dir, fmt.Sprint(id)), Tick: 5 * time.Millisecond})
	if err != nil {
		g.t.Fatal(err)
	}
	g.running[id], g.servers[id] = r, &http.Server{Handler: r}
	go g.servers[id].Serve(l)
}

func (g *group) stop(id int) {
	if r := g.running[id]; r != nil {
		g.servers[id].Close()
		r.Close()
		delete(g.running, id)
	}
}

// do calls f with the leader until it succeeds.
func (g *group) do(f func(ctx context.Context, r *Replica) error) {
	g.t.Helper()
	var last error
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		for _, r := range g.running {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			last = f(ctx, r)
			cancel()
			if last == nil {
				return
			}
			if errors.Is(last, ErrClosed) {
				g.t.Fatalf("server %d stopped by itself: %v", r.options.ID, r.Err())
			}
		}
	}
	g.t.Fatalf("no success in 10 s: %v", last)
}

func (g *group) put(key, value string) {
	g.t.Helper()
	g.do(func(ctx context.Context, r *Replica) error { return r.Put(ctx, key, value) })
}

func (g *group) want(key, want string) {
	g.t.Helper()
	g.do(func(ctx context.Context, r *Replica) error {
		value, ok, err := r.Get(ctx, key)
		if err == nil && (!ok || value != want) {
			g.t.Fatalf("Get(%q) = %q, %v; want %q", key, value, ok, want)
		}
		return err
	})
}

func (g *group) leader() int {
	g.t.Helper()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		for id, r := range g.running {
			if r.Status().State == "leader" {
				return id
			}
			select {
			case <-r.Done():
				g.t.Fatalf("server %d stopped by itself: %v", id, r.Err())
			default:
			}
		}
	}
	g.t.Fatal("no leader in 10 s")
	return 0
}

func TestThreeServers(t *testing.T) {
	g := newGroup(t, 3)
	g.put("city", "Madison")
	g.want("city", "Madison")
	g.do(func(ctx context.Context, r *Replica) error {
		existed, err := r.Delete(ctx, "city")
		if err == nil && !existed {
			t.Fatal("Delete says that the key did not exist")
		}
		return err
	})
	g.do(func(ctx context.Context, r *Replica) error {
		_, ok, err := r.Get(ctx, "city")
		if err == nil && ok {
			t.Fatal("the key is still there after Delete")
		}
		return err
	})
}

func TestOneServer(t *testing.T) {
	g := newGroup(t, 1)
	g.put("city", "Madison")
	g.stop(1)
	g.start(1, nil)
	g.want("city", "Madison")
}

func TestDataSurvivesTheLeader(t *testing.T) {
	g := newGroup(t, 3)
	for round := range 5 {
		key := fmt.Sprint("key", round)
		g.put(key, "x")
		old := g.leader()
		g.stop(old)
		g.want(key, "x")
		g.put(key, "y") // two of three servers are enough
		g.start(old, nil)
	}
	for round := range 5 {
		g.want(fmt.Sprint("key", round), "y")
	}
}

func TestAllServersRestart(t *testing.T) {
	g := newGroup(t, 3)
	g.put("city", "Madison")
	for id := range g.addrs {
		g.stop(id)
	}
	for id := range g.addrs {
		g.start(id, nil)
	}
	g.want("city", "Madison")
}

func TestOneOfThreeRefuses(t *testing.T) {
	g := newGroup(t, 3)
	g.put("city", "Madison")
	leader := g.leader()
	for id := range g.addrs {
		if id != leader {
			g.stop(id)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := g.running[leader].Put(ctx, "city", "Seattle"); !errors.Is(err, ErrUnknown) {
		t.Fatalf("Put without a majority: %v; want ErrUnknown", err)
	}
	if _, _, err := g.running[leader].Get(ctx, "city"); !errors.Is(err, ErrNoLeader) {
		t.Fatalf("Get without a majority: %v; want ErrNoLeader", err)
	}
}

func TestFollowerNamesTheLeader(t *testing.T) {
	g := newGroup(t, 3)
	g.put("city", "Madison")
	leader := g.leader()
	for id, r := range g.running {
		if id == leader {
			continue
		}
		var other NotLeader
		if err := r.Put(context.Background(), "a", "b"); !errors.As(err, &other) || other.Addr != g.addrs[leader] {
			t.Errorf("Put on follower %d: %v; want NotLeader with %s", id, err, g.addrs[leader])
		}
	}
}

func TestManyClients(t *testing.T) {
	g := newGroup(t, 3)
	g.put("ready", "yes")
	leader := g.running[g.leader()]
	var wg sync.WaitGroup
	for c := range 30 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 20 {
				key, value := fmt.Sprint("client", c), fmt.Sprint(i)
				if err := leader.Put(context.Background(), key, value); err != nil {
					t.Error(err)
				}
				// Without this guarantee a client might not see its own write.
				if got, _, err := leader.Get(context.Background(), key); err != nil || got != value {
					t.Errorf("Get(%q) = %q, %v; want %q", key, got, err, value)
				}
			}
		}()
	}
	wg.Wait()
}

type recorder struct{ sent []raft.Message }

func (r *recorder) send(m raft.Message) { r.sent = append(r.sent, m) }

// A vote that is not on the disk must not be sent. After a crash the server would forget it,
// vote again in the same term, and that term could get two leaders.
func TestNoVoteIsSentIfTheDiskFails(t *testing.T) {
	d, _, _, err := openDisk(t.TempDir(), true)
	if err != nil {
		t.Fatal(err)
	}
	d.log.Close() // from now on, every write fails
	sent := &recorder{}
	r := &Replica{network: sent, toDisk: make(chan []raft.Ready, 1), saved: make(chan saved, 1)}
	r.handle(raft.Ready{
		Save: true, State: raft.HardState{Term: 5, VotedFor: 2},
		AfterSave: []raft.Message{{Type: raft.VoteReply, From: 1, To: 2, Term: 5, OK: true}},
	})
	if len(sent.sent) > 0 {
		t.Fatalf("sent %v before the vote was on the disk", sent.sent)
	}
	close(r.toDisk)
	r.runDisk(d)
	if err := r.finishSave(<-r.saved); err == nil {
		t.Error("finishSave returned nil, but the disk is broken")
	}
	if len(sent.sent) > 0 {
		t.Errorf("sent %v, but the vote is not on the disk", sent.sent)
	}
}

// Everything that comes up while the disk is busy is saved together afterwards, in order.
func TestWritesShareOneFlush(t *testing.T) {
	r := &Replica{network: &recorder{}, toDisk: make(chan []raft.Ready, 1), saved: make(chan saved, 1)}
	for i := range uint64(5) {
		r.handle(raft.Ready{Entries: []raft.Entry{{Index: i + 1, Term: 1}}})
	}
	if first := <-r.toDisk; len(first) != 1 || first[0].Entries[0].Index != 1 {
		t.Fatalf("first flush: %v; want entry 1 alone", first)
	}
	r.busy = false
	r.startSave()
	second := <-r.toDisk
	if len(second) != 4 {
		t.Fatalf("second flush: %d writes; want 4", len(second))
	}
	for i, ready := range second {
		if ready.Entries[0].Index != uint64(i+2) {
			t.Fatalf("second flush: %v; want entries 2 to 5 in order", second)
		}
	}
}
