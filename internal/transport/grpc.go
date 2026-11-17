package transport

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/kelyonn/cerberus/internal/raft"
	"github.com/kelyonn/cerberus/internal/wire"
)

const (
	// ServiceName / method for the peer stream.
	peerService = "cerberus.Peer"
	peerMethod  = "/" + peerService + "/Raft"

	// MaxMessage bounds one Raft message. A snapshot travels as a single
	// message (ADR-009); gRPC streams it in frames underneath, which is the
	// chunking the paper describes, done by the layer built for it.
	MaxMessage = 1 << 30

	sendQueue = 4096
	inbound   = 4096
)

// GRPC is the real network transport: one client-streaming gRPC call per peer,
// carried over a lazily dialled, auto-reconnecting connection.
type GRPC struct {
	self    uint64
	resolve Resolver
	log     *slog.Logger

	in chan raft.Message

	mu     sync.Mutex
	peers  map[uint64]*peer
	closed bool
	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc
}

func NewGRPC(self uint64, resolve Resolver, log *slog.Logger) *GRPC {
	ctx, cancel := context.WithCancel(context.Background())
	return &GRPC{
		self: self, resolve: resolve, log: log,
		in:    make(chan raft.Message, inbound),
		peers: make(map[uint64]*peer),
		ctx:   ctx, cancel: cancel,
	}
}

func (t *GRPC) Recv() <-chan raft.Message { return t.in }

// Register installs the inbound peer service on a gRPC server.
func (t *GRPC) Register(s *grpc.Server) {
	s.RegisterService(&grpc.ServiceDesc{
		ServiceName: peerService,
		HandlerType: (*any)(nil),
		Streams: []grpc.StreamDesc{{
			StreamName:    "Raft",
			ClientStreams: true,
			Handler: func(_ any, stream grpc.ServerStream) error {
				for {
					var m wire.Msg
					if err := stream.RecvMsg(&m); err != nil {
						if err == io.EOF {
							return nil
						}
						return err
					}
					select {
					case t.in <- m.Message:
					default:
						// The driver is behind. Dropping is always safe for Raft;
						// blocking here would stall the sender's whole stream.
					}
				}
			},
		}},
	}, t)
}

// Send queues a message for a peer, starting that peer's sender on first use.
func (t *GRPC) Send(m raft.Message) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	p, ok := t.peers[m.To]
	if !ok {
		p = &peer{id: m.To, q: make(chan raft.Message, sendQueue)}
		t.peers[m.To] = p
		t.wg.Add(1)
		go t.sender(p)
	}
	t.mu.Unlock()

	select {
	case p.q <- m:
	default:
		// Queue full: the peer is down or slow. Drop, as the network would.
	}
}

type peer struct {
	id uint64
	q  chan raft.Message
}

// sender owns one outbound stream. On any error it tears the stream down,
// backs off, and redials; messages in flight are lost, which Raft tolerates.
func (t *GRPC) sender(p *peer) {
	defer t.wg.Done()
	backoff := 50 * time.Millisecond
	var (
		conn         *grpc.ClientConn
		stream       grpc.ClientStream
		cancelStream context.CancelFunc
		addr         string
	)
	teardown := func() {
		if cancelStream != nil {
			cancelStream()
			cancelStream = nil
		}
		stream = nil
		if conn != nil {
			_ = conn.Close()
			conn = nil
		}
	}
	defer teardown()

	for {
		select {
		case <-t.ctx.Done():
			return
		case m := <-p.q:
			if stream == nil {
				a, ok := t.resolve(p.id)
				if !ok {
					continue // unknown peer: drop
				}
				c, err := grpc.NewClient(a,
					grpc.WithTransportCredentials(insecure.NewCredentials()),
					grpc.WithDefaultCallOptions(
						grpc.CallContentSubtype(wire.CodecName),
						grpc.MaxCallSendMsgSize(MaxMessage),
						grpc.MaxCallRecvMsgSize(MaxMessage)),
				)
				if err != nil {
					t.log.Debug("peer dial failed", "peer", p.id, "addr", a, "err", err)
					t.sleep(backoff)
					continue
				}
				ctx, cancel := context.WithCancel(t.ctx)
				s, err := c.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true}, peerMethod)
				if err != nil {
					cancel()
					_ = c.Close()
					t.log.Debug("peer stream failed", "peer", p.id, "addr", a, "err", err)
					t.sleep(backoff)
					backoff = min(backoff*2, time.Second)
					continue
				}
				conn, stream, cancelStream, addr = c, s, cancel, a
			}
			if err := stream.SendMsg(&wire.Msg{Message: m}); err != nil {
				t.log.Debug("peer send failed; reconnecting", "peer", p.id, "addr", addr, "err", err)
				teardown()
				t.sleep(backoff)
				backoff = min(backoff*2, time.Second)
				continue
			}
			backoff = 50 * time.Millisecond
		}
	}
}

func (t *GRPC) sleep(d time.Duration) {
	select {
	case <-time.After(d):
	case <-t.ctx.Done():
	}
}

func (t *GRPC) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	t.mu.Unlock()
	t.cancel()
	t.wg.Wait()
	return nil
}
