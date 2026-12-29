package replica

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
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

	snapshotBytes int64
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
	r, err := Open(Options{
		ID: id, Addrs: g.addrs, Dir: filepath.Join(g.dir, fmt.Sprint(id)), Tick: 5 * time.Millisecond, SnapshotBytes: g.snapshotBytes,
	})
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

// waitFor waits until every running server fulfills the condition.
func (g *group) waitFor(what string, condition func(Status) bool) {
	g.t.Helper()
	for id, r := range g.running {
		for end := time.Now().Add(10 * time.Second); !condition(r.Status()); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(end) {
				g.t.Fatalf("server %d: not %s after 10 s: %+v", id, what, r.Status())
			}
		}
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
	// The third server may not have heard from the leader yet.
	g.waitFor("following a leader", func(s Status) bool { return s.Leader != raft.None })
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
	d, _, err := openDisk(t.TempDir(), true)
	if err != nil {
		t.Fatal(err)
	}
	d.log.Close() // from now on, every write fails
	sent := &recorder{}
	r := &Replica{disk: d, network: sent, options: Options{SnapshotBytes: 1}, toDisk: make(chan []raft.Ready, 1), saved: make(chan saved, 1)}
	r.handle(raft.Ready{
		Save: true, State: raft.HardState{Term: 5, VotedFor: 2},
		AfterSave: []raft.Message{{Type: raft.VoteReply, From: 1, To: 2, Term: 5, OK: true}},
	})
	if len(sent.sent) > 0 {
		t.Fatalf("sent %v before the vote was on the disk", sent.sent)
	}
	close(r.toDisk)
	r.runDisk()
	if err := r.finishSave(<-r.saved); err == nil {
		t.Error("finishSave returned nil, but the disk is broken")
	}
	if len(sent.sent) > 0 {
		t.Errorf("sent %v, but the vote is not on the disk", sent.sent)
	}
}

// Everything that comes up while the disk is busy is saved together afterwards, in order.
func TestWritesShareOneFlush(t *testing.T) {
	r := &Replica{network: &recorder{}, options: Options{SnapshotBytes: 1}, toDisk: make(chan []raft.Ready, 1), saved: make(chan saved, 1)}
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

func TestLogIsShortened(t *testing.T) {
	g := newGroup(t, 3)
	g.putMany(0, 200) // before the limit is set, so nothing happens yet
	for id := range g.addrs {
		g.stop(id)
	}
	g.snapshotBytes = 2000
	for id := range g.addrs {
		g.start(id, nil)
	}
	g.putMany(200, 400)
	g.waitFor("done with a snapshot", func(s Status) bool { return s.SnapshotAt > 200 })
	for id := range g.addrs {
		g.stop(id)
		file := filepath.Join(g.dir, fmt.Sprint(id), "raft-log")
		if info, err := os.Stat(file); err != nil || info.Size() > 10_000 {
			t.Errorf("%s has %v bytes after 400 changes; want less than 10,000 (%v)", file, info.Size(), err)
		}
		if files, _ := filepath.Glob(filepath.Join(g.dir, fmt.Sprint(id), "snapshot-*")); len(files) > 2 {
			t.Errorf("old snapshots are still there: %v", files)
		}
	}
	for id := range g.addrs {
		g.start(id, nil)
	}
	g.waitFor("back with all keys", func(s Status) bool { return s.Keys == 400 })
	for i := range 400 {
		g.want(fmt.Sprint("key", i), fmt.Sprint(i))
	}
}

func TestLateServerGetsASnapshot(t *testing.T) {
	g := newGroup(t, 3)
	g.put("deleted", "x")
	g.waitFor("ready", func(s Status) bool { return s.Keys == 1 })
	late := g.leader()%3 + 1
	g.stop(late)
	for id := range g.addrs { // the others get a small limit
		if id != late {
			g.stop(id)
		}
	}
	g.snapshotBytes = 2000
	for id := range g.addrs {
		if id != late {
			g.start(id, nil)
		}
	}
	g.do(func(ctx context.Context, r *Replica) error {
		_, err := r.Delete(ctx, "deleted")
		return err
	})
	g.putMany(0, 300)
	g.waitFor("done with a snapshot", func(s Status) bool { return s.SnapshotAt > 100 })
	g.start(late, nil)
	g.waitFor("in step", func(s Status) bool { return s.Keys == 300 })
	if at := g.running[late].Status().SnapshotAt; at < 100 {
		t.Errorf("the late server has all keys, but its snapshot is at %d", at)
	}
	g.stop(late)
	g.start(late, nil) // now from its own disk
	g.waitFor("back with all keys", func(s Status) bool { return s.Keys == 300 })
}

func (g *group) putMany(from, to int) {
	g.t.Helper()
	for i := from; i < to; i++ {
		g.put(fmt.Sprint("key", i), fmt.Sprint(i))
	}
}

// If the snapshot cannot be saved, the old log is all that is left, so it must stay.
func TestLogStaysIfTheSnapshotFails(t *testing.T) {
	dir := t.TempDir()
	d, _, err := openDisk(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.save([]raft.Ready{{Entries: []raft.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}}}}); err != nil {
		t.Fatal(err)
	}
	// A folder with this name makes the snapshot fail.
	if err := os.MkdirAll(filepath.Join(dir, "snapshot-9.tmp", "x"), 0o755); err != nil {
		t.Fatal(err)
	}
	err = d.save([]raft.Ready{{Rewrite: true, Snapshot: &raft.Snapshot{Index: 9, Term: 2, Data: []byte("data")}, Start: raft.Entry{Index: 9, Term: 2}}})
	if err == nil {
		t.Fatal("save returned nil, but the snapshot is not on the disk")
	}
	d.log.Close()
	d, found, err := openDisk(dir, true)
	if err != nil {
		t.Fatalf("after a restart: %v", err)
	}
	defer d.log.Close()
	if len(found.Entries) != 2 {
		t.Fatalf("after a restart the log has %d entries; want 2", len(found.Entries))
	}
}

// Everything that is written has to come back after a restart.
func TestDiskRoundTrip(t *testing.T) {
	dir := t.TempDir()
	d, _, err := openDisk(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	entry := func(index, term uint64) raft.Entry {
		return raft.Entry{Index: index, Term: term, Data: []byte(fmt.Sprint("change ", index, " of term ", term))}
	}
	for _, r := range []raft.Ready{
		{Save: true, State: raft.HardState{Term: 1, VotedFor: 2}, Entries: []raft.Entry{entry(1, 1), entry(2, 1), entry(3, 1)}},
		{Entries: []raft.Entry{entry(3, 2), entry(4, 2)}}, // replaces entry 3
		{Rewrite: true, State: raft.HardState{Term: 2, VotedFor: 3}, Start: raft.Entry{Index: 2, Term: 1}, Entries: []raft.Entry{entry(3, 2), entry(4, 2)}},
		{Entries: []raft.Entry{entry(5, 2)}},
		{Save: true, State: raft.HardState{Term: 4}, Entries: []raft.Entry{entry(4, 4)}}, // replaces entries 4 and 5
	} {
		if r.Rewrite {
			if err := d.saveSnapshot(raft.Snapshot{Index: 2, Term: 1, Data: []byte("data")}); err != nil {
				t.Fatal(err)
			}
		}
		if err := d.save([]raft.Ready{r}); err != nil {
			t.Fatal(err)
		}
	}
	d.log.Close()
	d, found, err := openDisk(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	defer d.log.Close()
	want := raft.Disk{
		State:    raft.HardState{Term: 4},
		Snapshot: raft.Snapshot{Index: 2, Term: 1, Data: []byte("data")},
		Start:    raft.Entry{Index: 2, Term: 1},
		Entries:  []raft.Entry{entry(3, 2), entry(4, 4)},
	}
	found.Start.Data = nil
	if !reflect.DeepEqual(found, want) {
		t.Fatalf("found %+v; want %+v", found, want)
	}
}

// Changes that come while a snapshot is being written belong to the log, not to the snapshot.
// Otherwise they would be applied twice after a restart.
func TestSnapshotDoesNotChangeWhileItIsWritten(t *testing.T) {
	d, _, err := openDisk(t.TempDir(), true)
	if err != nil {
		t.Fatal(err)
	}
	defer d.log.Close()
	r := &Replica{disk: d, options: Options{SnapshotBytes: 1}, logBytes: 1, data: map[string]string{}, snapshots: make(chan snapshotSaved, 1)}
	for i := range 10_000 {
		r.data[fmt.Sprint("key", i)] = "old"
	}
	r.startSnapshot()
	for i := range 10_000 {
		r.data[fmt.Sprint("key", i)] = "new"
	}
	data, err := decodeData((<-r.snapshots).snapshot.Data)
	if err != nil || len(data) != 10_000 {
		t.Fatalf("%d keys, %v; want 10,000", len(data), err)
	}
	for key, value := range data {
		if value != "old" {
			t.Fatalf("%s = %q in the snapshot; want the value from the start", key, value)
		}
	}
}

// The loop shortens the log when it hears that the snapshot is saved. So it must not hear that too early.
func TestFailedSnapshotIsReported(t *testing.T) {
	dir := t.TempDir()
	d, _, err := openDisk(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	defer d.log.Close()
	// A folder with this name makes the snapshot fail.
	if err := os.MkdirAll(filepath.Join(dir, "snapshot-5.tmp", "x"), 0o755); err != nil {
		t.Fatal(err)
	}
	r := &Replica{disk: d, options: Options{SnapshotBytes: 1}, logBytes: 1, applied: raft.Entry{Index: 5, Term: 1}, snapshots: make(chan snapshotSaved, 1)}
	r.startSnapshot()
	if s := <-r.snapshots; s.err == nil {
		t.Fatal("the loop would shorten the log now, but the snapshot is not on the disk")
	}
}
