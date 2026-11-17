package linz

import (
	"errors"
	"fmt"
	"math/rand"

	"github.com/anishathalye/porcupine"

	"github.com/kelyonn/cerberus/internal/raft"
	"github.com/kelyonn/cerberus/internal/store"
	"github.com/kelyonn/cerberus/test/harness"
)

// Workload parameters, in ticks.
const (
	attemptTimeout = 45  // give up on one attempt and try another node
	opDeadline     = 500 // give up on the whole operation; outcome unknown
)

// Recorder collects the operation history. Timestamps are simulated ticks, so a
// history is a pure function of the seed.
type Recorder struct {
	ops []porcupine.Operation
}

func (r *Recorder) History() []porcupine.Operation { return r.ops }

// finish closes the history: every operation still outstanding becomes
// Unknown, returning after everything else.
func (r *Recorder) add(op porcupine.Operation) { r.ops = append(r.ops, op) }

// Client is one simulated client with a single outstanding request and a
// monotonic sequence number — the contract the session table relies on
// (PRD §4.2).
type Client struct {
	id  int
	c   *harness.Cluster
	rng *rand.Rand
	rec *Recorder
	// shared across clients, to make CAS expectations hit sometimes
	recent *[]string

	seq uint64

	active  bool
	in      Input
	call    int64
	started uint64 // tick the operation was invoked
	attempt attempt
	hint    uint64
	counter int
}

type attempt struct {
	live     bool
	sentAt   uint64
	isRead   bool
	readID   uint64
	write    harness.WriteHandle
	waitTill uint64 // backoff after a refusal
}

func NewClient(id int, c *harness.Cluster, rng *rand.Rand, rec *Recorder, recent *[]string) *Client {
	return &Client{id: id, c: c, rng: rng, rec: rec, recent: recent}
}

// Tick advances the client by one simulated tick.
func (cl *Client) Tick() {
	now := cl.c.Now()
	if !cl.active {
		if cl.rng.Intn(4) == 0 {
			cl.begin(now)
		}
		return
	}

	if now-cl.started > opDeadline {
		cl.giveUp(now)
		return
	}

	if cl.attempt.live {
		cl.poll(now)
		return
	}
	if now >= cl.attempt.waitTill {
		cl.send(now)
	}
}

func (cl *Client) begin(now uint64) {
	keys := []string{"a", "b", "c"}
	in := Input{Key: keys[cl.rng.Intn(len(keys))]}
	switch r := cl.rng.Intn(10); {
	case r < 4:
		in.Kind = OpPut
		in.Value = cl.fresh()
	case r < 8:
		in.Kind = OpGet
	case r < 9:
		in.Kind = OpDelete
	default:
		in.Kind = OpCAS
		in.Value = cl.fresh()
		if rec := *cl.recent; len(rec) > 0 && cl.rng.Intn(5) != 0 {
			in.Expected = rec[cl.rng.Intn(len(rec))]
		} else {
			in.ExpectNone = true
		}
	}
	if in.Kind != OpGet {
		cl.seq++
	}
	cl.active, cl.in, cl.call, cl.started = true, in, int64(now), now
	cl.attempt = attempt{}
}

func (cl *Client) fresh() string {
	cl.counter++
	v := fmt.Sprintf("c%d.%d", cl.id, cl.counter)
	if len(*cl.recent) >= 8 {
		*cl.recent = (*cl.recent)[1:]
	}
	*cl.recent = append(*cl.recent, v)
	return v
}

// send makes one attempt against a node: the last known leader if we have one,
// otherwise any node. A deposed leader that has not noticed is a perfectly
// good target, and is exactly how stale reads would get served.
func (cl *Client) send(now uint64) {
	ids := cl.c.IDs()
	target := cl.hint
	if target == 0 || cl.rng.Intn(4) == 0 {
		target = ids[cl.rng.Intn(len(ids))]
	}

	if cl.in.Kind == OpGet {
		id, err := cl.c.StartRead(target, cl.in.Key)
		if err != nil {
			cl.refused(now, err)
			return
		}
		cl.attempt = attempt{live: true, sentAt: now, isRead: true, readID: id}
		return
	}

	h, err := cl.c.StartWrite(target, cl.command())
	if err != nil {
		cl.refused(now, err)
		return
	}
	cl.hint = target
	cl.attempt = attempt{live: true, sentAt: now, write: h}
}

func (cl *Client) command() []byte {
	cmd := store.Command{ClientID: uint64(cl.id) + 1, Seq: cl.seq, Key: cl.in.Key}
	switch cl.in.Kind {
	case OpPut:
		cmd.Kind, cmd.Value = store.KindPut, []byte(cl.in.Value)
	case OpDelete:
		cmd.Kind = store.KindDelete
	case OpCAS:
		cmd.Kind, cmd.Value = store.KindCAS, []byte(cl.in.Value)
		cmd.ExpectNone, cmd.Expected = cl.in.ExpectNone, []byte(cl.in.Expected)
	}
	return cmd.Encode()
}

// refused handles an immediate rejection: follow the redirect if there is one,
// otherwise back off briefly.
func (cl *Client) refused(now uint64, err error) {
	var nl *raft.NotLeaderError
	if errors.As(err, &nl) {
		cl.hint = nl.Leader
	} else {
		cl.hint = 0
	}
	cl.attempt = attempt{waitTill: now + 1 + uint64(cl.rng.Intn(4))}
}

func (cl *Client) poll(now uint64) {
	a := &cl.attempt
	if a.isRead {
		res, done := cl.c.PollRead(a.readID)
		switch {
		case done && res.Err == nil:
			cl.finish(now, Output{Found: res.Found, Value: string(res.Value)})
			return
		case done:
			cl.hint = 0
			cl.attempt = attempt{waitTill: now + 1}
			return
		}
	} else {
		res, err, done := cl.c.PollWrite(a.write)
		switch {
		case done && err == nil:
			cl.c.ForgetWrite(a.write)
			cl.finish(now, Output{OK: res.OK, Found: res.Found, Value: string(res.Value)})
			return
		case done:
			cl.c.ForgetWrite(a.write)
			cl.hint = 0
			cl.attempt = attempt{waitTill: now + 1}
			return
		}
	}
	if now-a.sentAt > attemptTimeout {
		if !a.isRead {
			cl.c.ForgetWrite(a.write)
		}
		cl.hint = 0
		cl.attempt = attempt{waitTill: now}
	}
}

func (cl *Client) finish(now uint64, out Output) {
	cl.rec.add(porcupine.Operation{
		ClientId: cl.id, Input: cl.in, Output: out, Call: cl.call, Return: int64(now),
	})
	cl.active = false
}

// giveUp ends an operation whose outcome the client never learned. A read has no
// effect, so it is simply dropped. A write may have been applied at any later
// point (a stale proposal can still commit), so it stays in the history as
// Unknown, returning after everything else.
func (cl *Client) giveUp(now uint64) {
	if cl.attempt.live && !cl.attempt.isRead {
		cl.c.ForgetWrite(cl.attempt.write)
	}
	if cl.in.Kind != OpGet {
		cl.rec.add(porcupine.Operation{
			ClientId: cl.id, Input: cl.in, Output: Output{Unknown: true},
			Call: cl.call, Return: int64(1) << 60,
		})
	}
	cl.active = false
}

// Drain gives every client's outstanding operation a final chance, then marks
// whatever is left as unknown.
func (cl *Client) Drain() {
	if cl.active {
		cl.giveUp(cl.c.Now())
	}
}
