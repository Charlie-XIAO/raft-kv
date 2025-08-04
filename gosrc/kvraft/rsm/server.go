package rsm

import (
	"bytes"
	"fmt"
	"log"
	"sync"

	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	"6.5840/tester"
)

type Inc struct{}

func (i Inc) String() string {
	return "Inc"
}

type IncRep struct{ N int }

func (i IncRep) String() string {
	return fmt.Sprintf("IncRep(%d)", i.N)
}

type Null struct{}

func (n Null) String() string {
	return "Null"
}

type NullRep struct{}

func (n NullRep) String() string {
	return "NullRep"
}

type Dec struct{}

func (d Dec) String() string {
	return "Dec"
}

type rsmSrv struct {
	ts      *Test
	me      int
	rsm     *RSM
	mu      sync.Mutex
	counter int
}

func makeRsmSrv(ts *Test, srv int, ends []*labrpc.ClientEnd, persister *tester.Persister,
	snapshot bool) *rsmSrv {
	labgob.Register(Op{})
	labgob.Register(Inc{})
	labgob.Register(IncRep{})
	labgob.Register(Null{})
	labgob.Register(NullRep{})
	labgob.Register(Dec{})

	_ = snapshot // Unused parameter

	s := rsmSrv{ts: ts, me: srv}
	s.rsm = MakeRSM(ends, srv, persister, ts.maxRaftState, &s)
	return &s
}

func (rs *rsmSrv) DoOp(req any) any {
	switch req.(type) {
	case Inc:
		rs.mu.Lock()
		rs.counter++
		rs.mu.Unlock()
		return &IncRep{rs.counter}
	case Null:
		return &NullRep{}
	default:
		log.Fatalf("DoOp should execute only Inc and not %T", req)
	}
	return nil
}

func (rs *rsmSrv) Snapshot() []byte {
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(rs.counter)
	return w.Bytes()
}

func (rs *rsmSrv) Restore(data []byte) {
	if len(data) < 1 {
		return
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var counter int
	if d.Decode(&counter) != nil {
		log.Fatalf("%v couldn't decode counter", rs.me)
	}
	rs.counter = counter
}

func (rs *rsmSrv) Kill() {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.rsm = nil
}

func (rs *rsmSrv) Raft() raftapi.Raft {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return rs.rsm.Raft()
}
