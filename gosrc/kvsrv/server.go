package kvsrv

import (
	"log"
	"sync"

	"6.5840/kvsrv/rpc"
	"6.5840/labrpc"
	"6.5840/tester"
)

const Debug = false

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf(format, a...)
	}
	return
}

// The KV server structure.
type KVServer struct {
	mu    sync.Mutex
	store *BTree
}

// Make a new KV server instance.
func MakeKVServer() *KVServer {
	return &KVServer{store: NewBTree(32)}
}

// Get the internal KV storage.
//
// This method is intended for use only by wrapper servers. This method is not
// mutex-protected and wrapper servers are responsible for locking.
func (kv *KVServer) GetStore() *BTree {
	return kv.store
}

// Set the internal KV storage.
//
// This method is intended for use only by wrapper servers. This method is not
// mutex-protected and wrapper servers are responsible for locking.
func (kv *KVServer) SetStore(store *BTree) {
	kv.store = store
}

// Get the value and version for a key.
//
// If the key does not exist, return ErrNoKey.
func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	if vv, ok := kv.store.Get(args.Key); ok {
		reply.Value = vv.V
		reply.Version = vv.Ver
		reply.Err = rpc.OK
	} else {
		reply.Err = rpc.ErrNoKey
	}
}

// Range search for keys in the given range in sorted order (both inclusive).
func (kv *KVServer) Range(args *rpc.RangeArgs, reply *rpc.RangeReply) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	// perform a B-tree range scan
	items := kv.store.Range(args.StartKey, args.EndKey)
	reply.Pairs = make([]rpc.KVPair, 0, len(items))
	for _, it := range items {
		reply.Pairs = append(reply.Pairs, rpc.KVPair{
			Key:     it.Key,
			Value:   it.Val.V,
			Version: it.Val.Ver,
		})
	}
	reply.Err = rpc.OK
}

// Update or install the value for a key.
//
// If the key exists: If the given version matches the current key version,
// update the value and increment the version. If the version does not match,
// return ErrVersion.
//
// If the key does not exist: If the given version is 0, install the value with
// version 1. If the version is not 0, return ErrNoKey.
func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	if vv, ok := kv.store.Get(args.Key); ok {
		if vv.Ver == args.Version {
			vv.V = args.Value
			vv.Ver++
			reply.Err = rpc.OK
		} else {
			reply.Err = rpc.ErrVersion
		}
	} else {
		if args.Version == 0 {
			kv.store.Set(args.Key, &VersionedValue{args.Value, 1})
			reply.Err = rpc.OK
		} else {
			reply.Err = rpc.ErrNoKey
		}
	}
}

// Kill this server.
//
// This method is not needed for this task.
func (kv *KVServer) Kill() {}

// Start a new KV server.
//
// The arguments can be ignored; they are for replicated KV servers.
func StartKVServer(ends []*labrpc.ClientEnd, gid tester.Tgid, srv int,
	persister *tester.Persister) []tester.IService {
	kv := MakeKVServer()
	return []tester.IService{kv}
}
