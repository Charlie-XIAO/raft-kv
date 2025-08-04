package kvraft

import (
	"bytes"
	"fmt"
	"sync"
	"sync/atomic"

	"6.5840/kvraft/rsm"
	"6.5840/kvsrv"
	"6.5840/kvsrv/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/tester"
)

// An entry for deduplicating client requests.
type DedupEntry struct {
	SeqNum int64 // Sequence number that uniquely identifies the request
	Result any   // The processing result of the client request
}

// The KV server structure.
//
// This is a wrapper around the non-replicated KV server. The mutex of this
// replicated KV server must be acquired before calling mutex-protected methods
// of the internal KV server to avoid deadlocks due to lock ordering.
type KVServer struct {
	mu         sync.Mutex
	me         int
	dead       int32
	rsm        *rsm.RSM             // The underlying replicated state machine
	internal   *kvsrv.KVServer      // The internal non-replicated KV server
	dedupTable map[int32]DedupEntry // Deduplication table keyed by client ID
}

// Handle a request from the replicated state machine.
func (kv *KVServer) DoOp(req any) any {
	// We need to support requests passed both as value and as pointer
	var cr ClerkRequest
	switch r := req.(type) {
	case ClerkRequest:
		cr = r
	case *ClerkRequest:
		cr = *r
	default:
		panic(fmt.Sprintf("KVServer %d: Unknown request type: %T", kv.me, req))
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()

	// The same client request could be resent multiple times (e.g., due to
	// network issues); we must deduplicate them to avoid executing the same
	// operation multiple times which could violate linearizability;
	// deduplication is done by both clerk ID and request sequence number
	if entry, exists := kv.dedupTable[cr.ClerkId]; exists {
		if entry.SeqNum == cr.SeqNum {
			return entry.Result
		}
	}

	var result any
	switch args := cr.Args.(type) {
	case rpc.GetArgs:
		reply := rpc.GetReply{}
		kv.internal.Get(&args, &reply)
		result = reply
	case rpc.PutArgs:
		reply := rpc.PutReply{}
		kv.internal.Put(&args, &reply)
		result = reply
	default:
		panic(fmt.Sprintf("KVServer %d: Unknown args type: %T", kv.me, args))
	}

	kv.dedupTable[cr.ClerkId] = DedupEntry{
		SeqNum: cr.SeqNum,
		Result: result,
	}
	return result
}

// Create a snapshot of the current KV server state.
func (kv *KVServer) Snapshot() []byte {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	writer := new(bytes.Buffer)
	encoder := labgob.NewEncoder(writer)
	encoder.Encode(kv.internal.GetStore().ExportDTO())
	encoder.Encode(kv.dedupTable)
	return writer.Bytes()
}

// Restore the KV server state from a snapshot.
func (kv *KVServer) Restore(data []byte) {
	if len(data) < 1 {
		return
	}
	reader := bytes.NewBuffer(data)
	decoder := labgob.NewDecoder(reader)

	var storeDTO *kvsrv.BTreeDTO
	var dedupTable map[int32]DedupEntry
	if decoder.Decode(&storeDTO) != nil || decoder.Decode(&dedupTable) != nil {
		panic(fmt.Sprintf("KVServer %d: failed to decode\n", kv.me))
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()

	kv.internal.SetStore(storeDTO.ImportDTO())
	kv.dedupTable = dedupTable
}

// Submit a Get request through Raft.
func (kv *KVServer) Get(req *ClerkRequest, reply *rpc.GetReply) {
	err, res := kv.rsm.Submit(req)
	if err != rpc.OK {
		reply.Err = err
		return
	}
	*reply = res.(rpc.GetReply)
}

// Submit a Range request through Raft.
func (kv *KVServer) Range(req *ClerkRequest, reply *rpc.RangeReply) {
	err, res := kv.rsm.Submit(req)
	if err != rpc.OK {
		reply.Err = err
		return
	}
	*reply = res.(rpc.RangeReply)
}

// Submit a Put request through Raft.
func (kv *KVServer) Put(req *ClerkRequest, reply *rpc.PutReply) {
	err, res := kv.rsm.Submit(req)
	if err != rpc.OK {
		reply.Err = err
		return
	}
	*reply = res.(rpc.PutReply)
}

// Kill this server.
//
// The tester calls this method when the instance will no longer be needed.
func (kv *KVServer) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
}

// Start a new KV server.
func StartKVServer(servers []*labrpc.ClientEnd, gid tester.Tgid, me int,
	persister *tester.Persister, maxRaftState int) []tester.IService {
	labgob.Register(rsm.Op{})
	labgob.Register(rpc.PutArgs{})
	labgob.Register(rpc.GetArgs{})
	labgob.Register(rpc.GetReply{})
	labgob.Register(rpc.PutReply{})
	labgob.Register(ClerkRequest{})
	labgob.Register(DedupEntry{})
	labgob.Register(kvsrv.VersionedValue{})

	kv := KVServer{
		me:         me,
		dead:       0,
		internal:   kvsrv.MakeKVServer(),
		dedupTable: make(map[int32]DedupEntry),
	}
	kv.rsm = rsm.MakeRSM(servers, me, persister, maxRaftState, &kv)
	return []tester.IService{&kv, kv.rsm.Raft()}
}
