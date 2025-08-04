package shardgrp

import (
	"bytes"
	"log"
	"sync"
	"sync/atomic"

	"6.5840/kvraft/rsm"
	kvsrv "6.5840/kvsrv"
	"6.5840/kvsrv/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/shardkv/shardcfg"
	"6.5840/shardkv/shardgrp/shardrpc"
	tester "6.5840/tester"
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
	gid        tester.Tgid                      // The shard group ID
	rsm        *rsm.RSM                         // The underlying replicated state machine
	internal   *kvsrv.KVServer                  // The internal non-replicated KV server
	dedupTable map[int32]DedupEntry             // Deduplication table keyed by client ID
	shids      map[shardcfg.Tshid]struct{}      // IDs of shards being served
	maxNum     map[shardcfg.Tshid]shardcfg.Tnum // Largest Num seen for each shard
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
		log.Fatalf("KVServer %d: Unknown request type: %T", kv.me, req)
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
		kv.doOpGet(&args, &reply)
		result = reply
	case rpc.PutArgs:
		reply := rpc.PutReply{}
		kv.doOpPut(&args, &reply)
		result = reply
	case shardrpc.FreezeShardArgs:
		reply := shardrpc.FreezeShardReply{}
		kv.doOpFreezeShard(&args, &reply)
		result = reply
	case shardrpc.InstallShardArgs:
		reply := shardrpc.InstallShardReply{}
		kv.doOpInstallShard(&args, &reply)
		result = reply
	case shardrpc.DeleteShardArgs:
		reply := shardrpc.DeleteShardReply{}
		kv.doOpDeleteShard(&args, &reply)
		result = reply
	default:
		log.Fatalf("KVServer %d: Unknown args type: %T", kv.me, args)
	}

	kv.dedupTable[cr.ClerkId] = DedupEntry{
		SeqNum: cr.SeqNum,
		Result: result,
	}
	return result
}

// Handler for Get request in the DoOp method.
//
// This method must be called with lock held.
func (kv *KVServer) doOpGet(args *rpc.GetArgs, reply *rpc.GetReply) {
	sh := shardcfg.Key2Shard(args.Key)
	if _, exists := kv.shids[sh]; !exists {
		reply.Err = rpc.ErrWrongGroup
		return
	}
	kv.internal.Get(args, reply)
}

// Handler for Put request in the DoOp method.
//
// This method must be called with lock held.
func (kv *KVServer) doOpPut(args *rpc.PutArgs, reply *rpc.PutReply) {
	sh := shardcfg.Key2Shard(args.Key)
	if _, exists := kv.shids[sh]; !exists {
		reply.Err = rpc.ErrWrongGroup
		return
	}
	kv.internal.Put(args, reply)
}

// Handler for FreezeShard request in the DoOp method.
//
// This method must be called with lock held.
func (kv *KVServer) doOpFreezeShard(args *shardrpc.FreezeShardArgs,
	reply *shardrpc.FreezeShardReply) {
	if args.Num <= kv.maxNum[args.Shard] {
		reply.Err = rpc.OK
		reply.Num = kv.maxNum[args.Shard]
		return
	}

	// Take a snapshot of data on this shard
	store := kv.internal.GetStore()
	state := make(map[string]*kvsrv.VersionedValue)
	store.Ascend("", func(k string, vv *kvsrv.VersionedValue) bool {
		if shardcfg.Key2Shard(k) == args.Shard {
			state[k] = vv
		}
		return true
	})

	// Encode the snapshot and send through the reply
	writer := new(bytes.Buffer)
	encoder := labgob.NewEncoder(writer)
	encoder.Encode(state)
	reply.State = writer.Bytes()
	reply.Num = args.Num
	reply.Err = rpc.OK

	// Remove the shard from the set of shards being served so that further Get
	// and Put requests can be properly rejected
	delete(kv.shids, args.Shard)
	kv.maxNum[args.Shard] = args.Num
}

// Handler for InstallShard request in the DoOp method.
//
// This method must be called with lock held.
func (kv *KVServer) doOpInstallShard(args *shardrpc.InstallShardArgs,
	reply *shardrpc.InstallShardReply) {
	if args.Num <= kv.maxNum[args.Shard] {
		reply.Err = rpc.OK
		return
	}

	// Install the state into the internal store
	var state map[string]*kvsrv.VersionedValue
	reader := bytes.NewBuffer(args.State)
	decoder := labgob.NewDecoder(reader)
	decoder.Decode(&state)
	store := kv.internal.GetStore()
	for k, vv := range state {
		store.Set(k, vv)
	}
	reply.Err = rpc.OK

	// Mark the shard as being served
	kv.shids[args.Shard] = struct{}{}
	kv.maxNum[args.Shard] = args.Num
}

// Handler for DeleteShard request in the DoOp method.
//
// This method must be called with lock held.
func (kv *KVServer) doOpDeleteShard(args *shardrpc.DeleteShardArgs,
	reply *shardrpc.DeleteShardReply) {
	if args.Num <= kv.maxNum[args.Shard] {
		reply.Err = rpc.OK
		return
	}

	// Remove all data on this shard from the internal store
	store := kv.internal.GetStore()
	newStore := kvsrv.NewBTree(32)
	store.Ascend("", func(k string, vv *kvsrv.VersionedValue) bool {
		if shardcfg.Key2Shard(k) != args.Shard {
			newStore.Set(k, vv)
		}
		return true
	})
	kv.internal.SetStore(newStore)
	reply.Err = rpc.OK

	// It is possible that these states are already updated in the FreezeShard
	// call, but repeating again is safe and will not cause any error
	delete(kv.shids, args.Shard)
	kv.maxNum[args.Shard] = args.Num
}

// Create a snapshot of the current KV server state.
func (kv *KVServer) Snapshot() []byte {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	writer := new(bytes.Buffer)
	encoder := labgob.NewEncoder(writer)
	encoder.Encode(kv.internal.GetStore().ExportDTO())
	encoder.Encode(kv.dedupTable)
	encoder.Encode(kv.shids)
	encoder.Encode(kv.maxNum)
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
	var shids map[shardcfg.Tshid]struct{}
	var maxNum map[shardcfg.Tshid]shardcfg.Tnum
	if decoder.Decode(&storeDTO) != nil ||
		decoder.Decode(&dedupTable) != nil ||
		decoder.Decode(&shids) != nil ||
		decoder.Decode(&maxNum) != nil {
		log.Fatalf("KVServer %d: failed to decode\n", kv.me)
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()

	kv.internal.SetStore(storeDTO.ImportDTO())
	kv.dedupTable = dedupTable
	kv.shids = shids
	kv.maxNum = maxNum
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

// Submit a Put request through Raft.
func (kv *KVServer) Put(req *ClerkRequest, reply *rpc.PutReply) {
	err, res := kv.rsm.Submit(req)
	if err != rpc.OK {
		reply.Err = err
		return
	}
	*reply = res.(rpc.PutReply)
}

// Submit a FreezeShard request through Raft.
func (kv *KVServer) FreezeShard(req *ClerkRequest, reply *shardrpc.FreezeShardReply) {
	err, res := kv.rsm.Submit(req)
	if err != rpc.OK {
		reply.Err = err
		return
	}
	*reply = res.(shardrpc.FreezeShardReply)
}

// Submit an InstallShard request through Raft.
func (kv *KVServer) InstallShard(req *ClerkRequest, reply *shardrpc.InstallShardReply) {
	err, res := kv.rsm.Submit(req)
	if err != rpc.OK {
		reply.Err = err
		return
	}
	*reply = res.(shardrpc.InstallShardReply)
}

// Submit a DeleteShard request through Raft.
func (kv *KVServer) DeleteShard(req *ClerkRequest, reply *shardrpc.DeleteShardReply) {
	err, res := kv.rsm.Submit(req)
	if err != rpc.OK {
		reply.Err = err
		return
	}
	*reply = res.(shardrpc.DeleteShardReply)
}

// Kill this server.
//
// The tester calls this method when the instance will no longer be needed.
func (kv *KVServer) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
}

// Start a new KV server for the given shard group ID.
func StartServerShardGrp(servers []*labrpc.ClientEnd, gid tester.Tgid, me int,
	persister *tester.Persister, maxRaftState int) []tester.IService {
	labgob.Register(rsm.Op{})
	labgob.Register(rpc.PutArgs{})
	labgob.Register(rpc.GetArgs{})
	labgob.Register(rpc.GetReply{})
	labgob.Register(rpc.PutReply{})
	labgob.Register(ClerkRequest{})
	labgob.Register(DedupEntry{})
	labgob.Register(kvsrv.VersionedValue{})
	labgob.Register(shardrpc.FreezeShardArgs{})
	labgob.Register(shardrpc.InstallShardArgs{})
	labgob.Register(shardrpc.DeleteShardArgs{})

	kv := KVServer{
		me:         me,
		dead:       0,
		gid:        gid,
		internal:   kvsrv.MakeKVServer(),
		dedupTable: make(map[int32]DedupEntry),
		shids:      make(map[shardcfg.Tshid]struct{}),
		maxNum:     make(map[shardcfg.Tshid]shardcfg.Tnum),
	}
	kv.rsm = rsm.MakeRSM(servers, me, persister, maxRaftState, &kv)

	// Upon creation, the first shard group Gid1 should initialize itself to own
	// all shards
	if kv.gid == shardcfg.Gid1 {
		for s := shardcfg.Tshid(0); s < shardcfg.NShards; s++ {
			kv.shids[s] = struct{}{}
		}
	}

	return []tester.IService{&kv, kv.rsm.Raft()}
}
