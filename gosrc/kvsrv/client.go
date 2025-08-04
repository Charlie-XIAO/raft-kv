package kvsrv

import (
	"time"

	"6.5840/kvsrv/rpc"
	"6.5840/kvtest"
	"6.5840/tester"
)

// The clerk structure that talks to the server.
type Clerk struct {
	clnt   *tester.Clnt
	server string
}

// Create a new clerk.
func MakeClerk(clnt *tester.Clnt, server string) kvtest.IKVClerk {
	return &Clerk{clnt, server}
}

// Fetch the current value and version for a key.
//
// It returns ErrNoKey if the key does not exist. It keeps trying forever in the
// face of all other errors.
func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	args := rpc.GetArgs{Key: key}
	reply := rpc.GetReply{}

	for !ck.clnt.Call(ck.server, "KVServer.Get", &args, &reply) {
		time.Sleep(10 * time.Millisecond)
	}
	return reply.Value, reply.Version, reply.Err
}

// Fetch the values and versions for a range of keys.
//
// It keeps trying forever in the face of all errors.
func (ck *Clerk) Range(start, end string) ([]rpc.KVPair, rpc.Err) {
	args := rpc.RangeArgs{StartKey: start, EndKey: end}
	reply := rpc.RangeReply{}

	for !ck.clnt.Call(ck.server, "KVServer.Range", &args, &reply) {
		time.Sleep(10 * time.Millisecond)
	}
	return reply.Pairs, reply.Err
}

// Update or install the value for a key.
//
// If the server reports ErrVersion on the first RPC, this returns ErrVersion
// because the put operation was definitely not performed at the server. If the
// server reports ErrVersion on a retry RPC, this returns ErrMaybe, because an
// earlier RPC might have been processed by the server successfully but the
// response was lost, and the clerk does not know if the put operation was
// performed or not.
func (ck *Clerk) Put(key, value string, version rpc.Tversion) rpc.Err {
	args := rpc.PutArgs{Key: key, Value: value, Version: version}
	reply := rpc.PutReply{}

	// First RPC, return the exact ok/error code if success
	if ck.clnt.Call(ck.server, "KVServer.Put", &args, &reply) {
		return reply.Err
	}

	// Retry RPCs until success, and ErrVersion becomes ErrMaybe
	time.Sleep(10 * time.Millisecond)
	for !ck.clnt.Call(ck.server, "KVServer.Put", &args, &reply) {
		time.Sleep(10 * time.Millisecond)
	}
	if reply.Err == rpc.ErrVersion {
		return rpc.ErrMaybe
	}
	return reply.Err
}
