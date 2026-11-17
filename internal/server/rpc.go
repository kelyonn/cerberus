package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/kelyonn/cerberus/internal/api"
	"github.com/kelyonn/cerberus/internal/raft"
	"github.com/kelyonn/cerberus/internal/store"
)

// requestTimeout bounds how long a handler waits for commit+apply. Past it the
// client is told the outcome is unknown, and retries with the same sequence
// number — which is exactly what the session table makes safe.
const requestTimeout = 3 * time.Second

func (s *Server) registerKV(g *grpc.Server) {
	g.RegisterService(&grpc.ServiceDesc{
		ServiceName: api.ServiceName,
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			{MethodName: "Write", Handler: unary(s.handleWrite, func() any { return new(api.WriteReq) })},
			{MethodName: "Read", Handler: unary(s.handleRead, func() any { return new(api.ReadReq) })},
			{MethodName: "Status", Handler: unary(s.handleStatus, func() any { return new(api.StatusReq) })},
			{MethodName: "Conf", Handler: unary(s.handleConf, func() any { return new(api.ConfReq) })},
		},
	}, s)
}

func unary(h func(context.Context, any) any, newReq func() any) func(any, context.Context, func(any) error, grpc.UnaryServerInterceptor) (any, error) {
	return func(_ any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
		req := newReq()
		if err := dec(req); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "decoding request: %v", err)
		}
		return h(ctx, req), nil
	}
}

// redirect turns a core error into a client-actionable response.
func (s *Server) redirect(err error) api.Redirect {
	var nl *raft.NotLeaderError
	switch {
	case err == nil:
		return api.Redirect{Code: api.CodeOK}
	case errors.As(err, &nl):
		r := api.Redirect{Code: api.CodeNotLeader, Leader: nl.Leader, Msg: err.Error()}
		if nl.Leader != raft.None {
			r.LeaderAddr, _ = s.addrOf(nl.Leader)
		} else {
			r.Code = api.CodeUnavailable
		}
		return r
	case errors.Is(err, raft.ErrReadNotReady), errors.Is(err, raft.ErrConfNotReady),
		errors.Is(err, raft.ErrConfChangePending), errors.Is(err, errOverwritten), errors.Is(err, errSnapshotted):
		return api.Redirect{Code: api.CodeUnavailable, Msg: err.Error()}
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return api.Redirect{Code: api.CodeTimeout, Msg: "timed out waiting for the cluster; outcome unknown"}
	case errors.Is(err, errBadRequest), errors.Is(err, raft.ErrBadConfChange):
		return api.Redirect{Code: api.CodeBadRequest, Msg: err.Error()}
	}
	return api.Redirect{Code: api.CodeUnavailable, Msg: err.Error()}
}

func (s *Server) handleWrite(ctx context.Context, v any) any {
	req := v.(*api.WriteReq)
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	cmd := store.Command{ClientID: req.ClientID, Seq: req.Seq, Key: req.Key,
		Value: req.Value, ExpectNone: req.ExpectNone, Expected: req.Expected}
	switch req.Kind {
	case "put":
		cmd.Kind = store.KindPut
	case "delete":
		cmd.Kind = store.KindDelete
	case "cas":
		cmd.Kind = store.KindCAS
	default:
		return &api.WriteResp{Redirect: api.Redirect{Code: api.CodeBadRequest, Msg: fmt.Sprintf("unknown kind %q", req.Kind)}}
	}
	if req.ClientID == 0 {
		return &api.WriteResp{Redirect: api.Redirect{Code: api.CodeBadRequest, Msg: "client_id must be non-zero: retries are deduplicated by (client_id, seq)"}}
	}

	res, err := s.Propose(ctx, cmd)
	if err != nil {
		return &api.WriteResp{Redirect: s.redirect(err)}
	}
	return &api.WriteResp{OK: res.OK, Found: res.Found, Value: res.Value, Stale: res.Stale}
}

func (s *Server) handleRead(ctx context.Context, v any) any {
	req := v.(*api.ReadReq)
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	val, found, err := s.Read(ctx, req.Key)
	if err != nil {
		return &api.ReadResp{Redirect: s.redirect(err)}
	}
	return &api.ReadResp{Found: found, Value: val}
}

func (s *Server) handleStatus(_ context.Context, _ any) any {
	st, addrs, keys := s.Status()
	return &api.StatusResp{
		ID: st.ID, Role: st.Role.String(), Term: st.Term, Vote: st.Vote, Lead: st.Lead,
		Commit: st.Commit, Applied: st.Applied, LastIndex: st.LastIndex, SnapIndex: st.SnapIndex,
		Voters: st.Conf.Voters, Learners: st.Conf.Learners, Addrs: addrs, Keys: keys,
		Counters: s.Counters(),
	}
}

func (s *Server) handleConf(ctx context.Context, v any) any {
	req := v.(*api.ConfReq)
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	err := s.ChangeMembership(ctx, req.Op, req.ID, req.Addr)
	return &api.ConfResp{Redirect: s.redirect(err)}
}

// --- debug endpoint ---------------------------------------------------------

func (s *Server) startDebug() {
	mux := http.NewServeMux()
	// raftstate: the full node state as JSON — indispensable when a cluster
	// wedges (ARCHITECTURE.md §9).
	mux.HandleFunc("/raftstate", func(w http.ResponseWriter, _ *http.Request) {
		resp := s.handleStatus(context.Background(), nil).(*api.StatusResp)
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(resp)
	})
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		if err := s.Err(); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		st, _, keys := s.Status()
		fmt.Fprintf(w, "cerberus_term %d\ncerberus_commit_index %d\ncerberus_applied_index %d\ncerberus_apply_lag %d\ncerberus_keys %d\n",
			st.Term, st.Commit, st.Applied, st.Commit-st.Applied, keys)
		for k, v := range s.Counters() {
			fmt.Fprintf(w, "cerberus_%s %s\n", k, strconv.FormatInt(v, 10))
		}
	})
	s.httpSrv = &http.Server{Addr: s.cfg.DebugAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if err := s.httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.log.Error("debug endpoint stopped", "err", err)
		}
	}()
}
