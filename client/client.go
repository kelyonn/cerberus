// Package client is the Cerberus client library: leader discovery, redirects,
// and retries that are safe because every write carries a session identity.
//
// A client may contact any node. A non-leader answers with a redirect; a client
// that times out retries — and a retried Put must not apply twice, so each
// logical operation is stamped once with (ClientID, Seq) and every retry of it
// carries the same pair. The state machine's session table does the rest
// (PRD §4.2).
package client

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/kelyonn/cerberus/internal/api"
	"github.com/kelyonn/cerberus/internal/wire"
)

// Client is safe for concurrent use, but serialises operations: one outstanding
// request per session is the contract the server's dedup relies on.
type Client struct {
	addrs []string
	id    uint64

	mu     sync.Mutex // serialises operations and guards everything below
	seq    uint64
	conns  map[string]*grpc.ClientConn
	leader string
	next   int
}

// New creates a client that bootstraps from any of addrs.
func New(addrs []string) (*Client, error) {
	if len(addrs) == 0 {
		return nil, errors.New("client: at least one address required")
	}
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return nil, fmt.Errorf("client: generating session id: %w", err)
	}
	id := binary.BigEndian.Uint64(b[:])
	if id == 0 {
		id = 1
	}
	return &Client{addrs: append([]string(nil), addrs...), id: id, conns: make(map[string]*grpc.ClientConn)}, nil
}

// SessionID is this client's identity in the servers' session tables.
func (c *Client) SessionID() uint64 { return c.id }

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var errs []error
	for _, cc := range c.conns {
		errs = append(errs, cc.Close())
	}
	c.conns = map[string]*grpc.ClientConn{}
	return errors.Join(errs...)
}

func (c *Client) conn(addr string) (*grpc.ClientConn, error) {
	if cc, ok := c.conns[addr]; ok {
		return cc, nil
	}
	cc, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.CallContentSubtype(wire.CodecName)))
	if err != nil {
		return nil, err
	}
	c.conns[addr] = cc
	return cc, nil
}

// ErrNoLeader is returned when the context ends without ever reaching a leader.
var ErrNoLeader = errors.New("client: no leader reachable")

// pick chooses where to send the next attempt.
func (c *Client) pick() string {
	if c.leader != "" {
		return c.leader
	}
	a := c.addrs[c.next%len(c.addrs)]
	c.next++
	return a
}

// call sends one request, following redirects and retrying until it gets a
// definitive answer or ctx ends. Retrying is safe for reads (no effect) and for
// writes (same Seq, deduplicated). redirect extracts the response's Redirect.
func (c *Client) call(ctx context.Context, method string, req any, newResp func() any, redirect func(any) *api.Redirect) (any, error) {
	var last error = ErrNoLeader
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("%w (last error: %v)", err, last)
		}
		addr := c.pick()
		cc, err := c.conn(addr)
		if err != nil {
			last = err
			c.leader = ""
			continue
		}
		resp := newResp()
		attemptCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = cc.Invoke(attemptCtx, method, req, resp)
		cancel()
		if err != nil {
			last = err
			c.leader = "" // that node may be down; try another
			c.backoff(ctx, attempt)
			continue
		}
		r := redirect(resp)
		switch r.Code {
		case api.CodeOK:
			return resp, nil
		case api.CodeNotLeader:
			last = fmt.Errorf("not leader: %s", r.Msg)
			c.leader = r.LeaderAddr
		case api.CodeUnavailable, api.CodeTimeout:
			last = fmt.Errorf("%s: %s", r.Code, r.Msg)
			c.leader = ""
			c.backoff(ctx, attempt)
		case api.CodeBadRequest:
			return nil, fmt.Errorf("client: %s", r.Msg)
		}
	}
}

func (c *Client) backoff(ctx context.Context, attempt int) {
	d := min(time.Duration(20<<min(attempt, 4))*time.Millisecond, 400*time.Millisecond)
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}

func (c *Client) write(ctx context.Context, req api.WriteReq) (*api.WriteResp, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	req.ClientID, req.Seq = c.id, c.seq // stamped ONCE; every retry reuses it
	r, err := c.call(ctx, api.MethodWrite, &req,
		func() any { return new(api.WriteResp) },
		func(v any) *api.Redirect { return &v.(*api.WriteResp).Redirect })
	if err != nil {
		return nil, err
	}
	return r.(*api.WriteResp), nil
}

// Put replicates key=value and returns once it is committed and applied.
func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	_, err := c.write(ctx, api.WriteReq{Kind: "put", Key: key, Value: value})
	return err
}

// Delete removes key and reports whether it existed.
func (c *Client) Delete(ctx context.Context, key string) (existed bool, err error) {
	r, err := c.write(ctx, api.WriteReq{Kind: "delete", Key: key})
	if err != nil {
		return false, err
	}
	return r.Found, nil
}

// CASResult is the outcome of a compare-and-swap.
type CASResult struct {
	// Swapped: the value was replaced.
	Swapped bool
	// Found: the key existed when the CAS was evaluated.
	Found bool
	// Current: on failure, the value the key actually held.
	Current []byte
}

// CAS atomically sets key to value if its current value equals expected.
func (c *Client) CAS(ctx context.Context, key string, expected, value []byte) (CASResult, error) {
	r, err := c.write(ctx, api.WriteReq{Kind: "cas", Key: key, Expected: expected, Value: value})
	if err != nil {
		return CASResult{}, err
	}
	return CASResult{Swapped: r.OK, Found: r.Found, Current: r.Value}, nil
}

// CASAbsent sets key to value only if it does not exist.
func (c *Client) CASAbsent(ctx context.Context, key string, value []byte) (CASResult, error) {
	r, err := c.write(ctx, api.WriteReq{Kind: "cas", Key: key, ExpectNone: true, Value: value})
	if err != nil {
		return CASResult{}, err
	}
	return CASResult{Swapped: r.OK, Found: r.Found, Current: r.Value}, nil
}

// Get is a linearizable read (ReadIndex through the leader).
func (c *Client) Get(ctx context.Context, key string) (value []byte, found bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, err := c.call(ctx, api.MethodRead, &api.ReadReq{Key: key},
		func() any { return new(api.ReadResp) },
		func(v any) *api.Redirect { return &v.(*api.ReadResp).Redirect })
	if err != nil {
		return nil, false, err
	}
	resp := r.(*api.ReadResp)
	return resp.Value, resp.Found, nil
}

// Status asks one specific node for its view of the cluster.
func (c *Client) Status(ctx context.Context, addr string) (*api.StatusResp, error) {
	c.mu.Lock()
	cc, err := c.conn(addr)
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	var resp api.StatusResp
	if err := cc.Invoke(ctx, api.MethodStat, &api.StatusReq{}, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// Conf changes membership: op is "add" (as a learner), "promote" or "remove".
// It is sent to the leader and not retried blindly past a definitive refusal.
func (c *Client) Conf(ctx context.Context, op string, id uint64, addr string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, err := c.call(ctx, api.MethodConf, &api.ConfReq{Op: op, ID: id, Addr: addr},
		func() any { return new(api.ConfResp) },
		func(v any) *api.Redirect { return &v.(*api.ConfResp).Redirect })
	return err
}
