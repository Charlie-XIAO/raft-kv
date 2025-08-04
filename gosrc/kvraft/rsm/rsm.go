package rsm

import (
	"fmt"
	"sync"
	"time"

	"6.5840/kvsrv/rpc"
	"6.5840/labrpc"
	"6.5840/raft"
	"6.5840/raftapi"
	"6.5840/tester"
)

// Whether to plug in another Raft implementation besides 6.5840/raft
var useRaftStateMachine bool

// An operation to be executed by the state machine.
type Op struct {
	Req    any   // The request to be executed
	SeqNum int64 // The unique sequence number
}

func (op Op) String() string {
	return fmt.Sprintf("{%d:%v}", op.SeqNum, op.Req)
}

// The state machine interface.
//
// A server that wants to replicate itself calls MakeRSM and must implement this
// interface. It allows the rsm package to interact with the server for server-
// specific operations. DoOp executes an operation (e.g., a Get or Put request).
// Snapshot and Restore are for snapshotting and restoring the server's state.
type StateMachine interface {
	DoOp(any) any
	Snapshot() []byte
	Restore([]byte)
}

// A pending request item.
type pendingItem struct {
	op    Op       // The operation that was submitted
	index int      // The expected log index
	ch    chan any // Channel for delivering the result
}

// The replicated state machine structure.
type RSM struct {
	mu           sync.Mutex
	me           int                   // Index of this server
	rf           raftapi.Raft          // The underlying Raft instance
	applyCh      chan raftapi.ApplyMsg // Raft's apply channel
	maxRaftState int                   // Maximum size of Raft's saved state (-1 means no limit)
	sm           StateMachine          // The state machine to be replicated
	pending      map[int]pendingItem   // Pending requests
	nextSeqNum   int64                 // Next available sequence number for a request
	done         chan struct{}         // Closed when server shuts down
}

// Make a new replicated state machine instance.
//
// The servers array is the ports of the servers that will cooperate via Raft to
// form the fault-tolerant KV service. The me argument is the index of the
// current server in the servers array.
//
// The persister is for storing Raft state and snapshots via the underlying Raft
// implementation. The RSM should snapshot when Raft's saved state exceeds
// maxRaftState bytes, in order to allow Raft to garbage-collect its log. If
// maxRaftState is -1, snapshotting is disabled.
func MakeRSM(servers []*labrpc.ClientEnd, me int, persister *tester.Persister,
	maxRaftState int, sm StateMachine) *RSM {
	rsm := RSM{
		me:           me,
		maxRaftState: maxRaftState,
		applyCh:      make(chan raftapi.ApplyMsg),
		sm:           sm,
		pending:      make(map[int]pendingItem),
		nextSeqNum:   0,
		done:         make(chan struct{}),
	}
	if !useRaftStateMachine {
		rsm.rf = raft.Make(servers, me, persister, rsm.applyCh)
	}
	rsm.sm.Restore(persister.ReadSnapshot())
	go rsm.applier()
	return &rsm
}

// Return the underlying Raft instance.
func (rsm *RSM) Raft() raftapi.Raft {
	return rsm.rf
}

// Submit a command to Raft and wait for it to be committed.
//
// This method returns ErrWrongLeader if it is not the leader, in which case the
// client should find the correct leader and try again. Otherwise, it waits for
// the command to be committed and hands back the execution result as the second
// return value.
func (rsm *RSM) Submit(req any) (rpc.Err, any) {
	rsm.mu.Lock()
	seqNum := rsm.nextSeqNum
	rsm.nextSeqNum++

	// We cannot release the lock until we add the pending item to the map,
	// otherwise we may miss the apply result which can lead to infinitely
	// blocking on the channel
	op := Op{Req: req, SeqNum: seqNum}
	index, _, isLeader := rsm.rf.Start(op)
	if !isLeader {
		rsm.mu.Unlock()
		return rpc.ErrWrongLeader, nil
	}

	ch := make(chan any, 1) // Buffered to avoid (blocking) deadlock
	rsm.pending[index] = pendingItem{op, index, ch}
	rsm.mu.Unlock()

	for {
		select {
		case res := <-ch:
			if res == nil {
				return rpc.ErrWrongLeader, nil // Mismatch detected
			}
			return rpc.OK, res
		case <-time.After(100 * time.Millisecond):
			_, stillLeader := rsm.rf.GetState()
			if !stillLeader {
				rsm.mu.Lock()
				delete(rsm.pending, index)
				rsm.mu.Unlock()
				return rpc.ErrWrongLeader, nil
			}
		case <-rsm.done:
			rsm.mu.Lock()
			delete(rsm.pending, index)
			rsm.mu.Unlock()
			return rpc.ErrWrongLeader, nil
		}
	}
}

// The applier goroutine.
//
// For each message received on the apply channel, it calls DoOp on the state
// machine to execute the operation. If the message was from Submit, it collects
// the return value of DoOp and hands it back to the client that called Submit
// or notifies a mismatch by sending back nil. Otherwise it ignores the result.
func (rsm *RSM) applier() {
	for msg := range rsm.applyCh {
		if msg.SnapshotValid {
			rsm.sm.Restore(msg.Snapshot)
			continue
		}
		if !msg.CommandValid {
			continue
		}
		op := msg.Command.(Op)
		result := rsm.sm.DoOp(op.Req)

		// If no pending item at this index exists, the applied operation was
		// not initiated by Submit (likely replayed during recovery), in which
		// case we do not need to notify any client; otherwise, we verify that
		// the originally submitted operation matches the one applied; if not,
		// this indicates a leadership loss after submission (and a different
		// operation was committed and applied at this index) and we notify
		// the client of this mismatch; if they do match, we hand the result
		// back to the client
		rsm.mu.Lock()
		if pending, exists := rsm.pending[msg.CommandIndex]; exists {
			if pending.op.SeqNum != op.SeqNum {
				pending.ch <- nil
			} else {
				pending.ch <- result
			}
			delete(rsm.pending, msg.CommandIndex)
		}
		rsm.mu.Unlock()

		if rsm.maxRaftState != -1 && rsm.rf.PersistBytes() >= rsm.maxRaftState {
			snap := rsm.sm.Snapshot()
			rsm.rf.Snapshot(msg.CommandIndex, snap)
		}
	}

	// The apply channel is closed which means Raft is shutting down; we close
	// the done channel so that select case <-rsm.done will be triggered and
	// each Submit can properly terminate
	close(rsm.done)
}
