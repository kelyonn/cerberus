// Package api is the client-facing RPC surface: plain structs, carried as JSON
// over gRPC (see internal/wire for why).
package api

// Service and method names, shared by server and client.
const (
	ServiceName = "cerberus.KV"
	MethodWrite = "/" + ServiceName + "/Write"
	MethodRead  = "/" + ServiceName + "/Read"
	MethodStat  = "/" + ServiceName + "/Status"
	MethodConf  = "/" + ServiceName + "/Conf"
)

// Code classifies a response. Anything but CodeOK tells the client what to do next.
type Code int

const (
	CodeOK Code = iota
	// CodeNotLeader: this node is not the leader. Leader/LeaderAddr say where to go, if known.
	CodeNotLeader
	// CodeUnavailable: no leader right now, or the leader is not ready (just elected,
	// or it lost leadership mid-request). Retry shortly, anywhere.
	CodeUnavailable
	// CodeTimeout: the request was accepted but its outcome is unknown. Safe to
	// retry a write ONLY with the same (ClientID, Seq) — that is what the session
	// table is for.
	CodeTimeout
	// CodeBadRequest: the request itself is wrong; retrying will not help.
	CodeBadRequest
)

func (c Code) String() string {
	switch c {
	case CodeOK:
		return "ok"
	case CodeNotLeader:
		return "not leader"
	case CodeUnavailable:
		return "unavailable"
	case CodeTimeout:
		return "timeout"
	case CodeBadRequest:
		return "bad request"
	}
	return "unknown"
}

// Redirect is embedded in every response so clients can follow the leader.
type Redirect struct {
	Code       Code   `json:"code"`
	Msg        string `json:"msg,omitempty"`
	Leader     uint64 `json:"leader,omitempty"`
	LeaderAddr string `json:"leader_addr,omitempty"`
}

type WriteReq struct {
	ClientID   uint64 `json:"client_id"`
	Seq        uint64 `json:"seq"`
	Kind       string `json:"kind"` // "put" | "delete" | "cas"
	Key        string `json:"key"`
	Value      []byte `json:"value,omitempty"`
	ExpectNone bool   `json:"expect_none,omitempty"`
	Expected   []byte `json:"expected,omitempty"`
}

type WriteResp struct {
	Redirect
	OK    bool   `json:"ok"`
	Found bool   `json:"found"`
	Value []byte `json:"value,omitempty"` // failed CAS: the current value
	Stale bool   `json:"stale,omitempty"`
}

type ReadReq struct {
	Key string `json:"key"`
}

type ReadResp struct {
	Redirect
	Found bool   `json:"found"`
	Value []byte `json:"value,omitempty"`
}

type StatusReq struct{}

type StatusResp struct {
	Redirect
	ID        uint64            `json:"id"`
	Role      string            `json:"role"`
	Term      uint64            `json:"term"`
	Vote      uint64            `json:"vote"`
	Lead      uint64            `json:"lead"`
	Commit    uint64            `json:"commit"`
	Applied   uint64            `json:"applied"`
	LastIndex uint64            `json:"last_index"`
	SnapIndex uint64            `json:"snap_index"`
	Voters    []uint64          `json:"voters"`
	Learners  []uint64          `json:"learners"`
	Addrs     map[uint64]string `json:"addrs"`
	Keys      int               `json:"keys"`
	Counters  map[string]int64  `json:"counters"`
}

// ConfReq changes cluster membership. Op is "add" (as a learner), "promote" or "remove".
type ConfReq struct {
	Op   string `json:"op"`
	ID   uint64 `json:"id"`
	Addr string `json:"addr,omitempty"` // required for "add"
}

type ConfResp struct {
	Redirect
}
