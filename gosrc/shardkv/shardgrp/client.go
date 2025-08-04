package shardgrp

import (
	"math/rand"
	"time"

	"6.5840/kvsrv/rpc"
	"6.5840/shardkv/shardcfg"
	"6.5840/shardkv/shardgrp/shardrpc"
	tester "6.5840/tester"
)

// The clerk structure that talks to the server.
type Clerk struct {
	clnt       *tester.Clnt
	servers    []string
	id         int32 // Unique ID
	leader     int   // Index of current leader server
	nextSeqNum int64 // Next available sequence number for a request
}

// A clerk request that wraps the arguments with essential metadata.
//
// This structure allows the server to uniquely identify a request by its clerk
// ID and sequence number, which is crucial for deduplication and ensuring that
// the same request is not executed multiple times.
type ClerkRequest struct {
	Args    any
	ClerkId int32 // Unique ID of this clerk
	SeqNum  int64 // Unique sequence number for this request
}

// Create a new clerk.
func MakeClerk(clnt *tester.Clnt, servers []string) *Clerk {
	ck := Clerk{
		clnt:       clnt,
		servers:    servers,
		id:         rand.Int31(),
		leader:     0,
		nextSeqNum: 0,
	}
	return &ck
}

// Fetch the current value and version for a key.
//
// It returns ErrNoKey if the key does not exist. It keeps trying forever in the
// face of all other errors.
func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	req := ClerkRequest{
		Args:    rpc.GetArgs{Key: key},
		ClerkId: ck.id,
		SeqNum:  ck.nextSeqNum,
	}
	ck.nextSeqNum++

	for {
		n := len(ck.servers)
		anyOk := false
		for i := range n {
			leaderGuess := (ck.leader + i) % n
			reply := rpc.GetReply{}
			if !ck.clnt.Call(ck.servers[leaderGuess], "KVServer.Get", &req, &reply) {
				continue
			}
			anyOk = true
			if reply.Err != rpc.ErrWrongLeader {
				ck.leader = leaderGuess
				return reply.Value, reply.Version, reply.Err
			}
		}
		if !anyOk {
			return "", 0, rpc.ErrWrongGroup
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Fetch the values and versions for a range of keys.
func (ck *Clerk) Range(start, end string) ([]rpc.KVPair, rpc.Err) {
	req := ClerkRequest{
		Args:    rpc.RangeArgs{StartKey: start, EndKey: end},
		ClerkId: ck.id,
		SeqNum:  ck.nextSeqNum,
	}
	ck.nextSeqNum++

	for {
		n := len(ck.servers)
		anyOk := false
		for i := range n {
			leaderGuess := (ck.leader + i) % n
			reply := rpc.RangeReply{}
			if !ck.clnt.Call(ck.servers[leaderGuess], "KVServer.Range", &req, &reply) {
				continue
			}
			anyOk = true
			if reply.Err != rpc.ErrWrongLeader {
				ck.leader = leaderGuess
				return reply.Pairs, reply.Err
			}
		}
		if !anyOk {
			return nil, rpc.ErrWrongGroup
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Update or install the value for a key.
//
// If the server reports ErrVersion on the first RPC, this returns ErrVersion
// because the put operation was definitely not performed at the server. If the
// server reports ErrVersion on a retry RPC, this returns ErrMaybe, because an
// earlier RPC might have been processed by the server successfully but the
// response was lost, and the clerk does not know if the put operation was
// performed or not.
func (ck *Clerk) Put(key string, value string, version rpc.Tversion) rpc.Err {
	req := ClerkRequest{
		Args:    rpc.PutArgs{Key: key, Value: value, Version: version},
		ClerkId: ck.id,
		SeqNum:  ck.nextSeqNum,
	}
	ck.nextSeqNum++
	firstAttempt := true

	for {
		n := len(ck.servers)
		anyOk := false
		for i := range n {
			leaderGuess := (ck.leader + i) % n
			reply := rpc.PutReply{}
			if !ck.clnt.Call(ck.servers[leaderGuess], "KVServer.Put", &req, &reply) {
				continue
			}
			anyOk = true
			if reply.Err != rpc.ErrWrongLeader {
				ck.leader = leaderGuess
				if reply.Err == rpc.ErrVersion && !firstAttempt {
					return rpc.ErrMaybe
				}
				return reply.Err
			}
		}
		if !anyOk {
			return rpc.ErrWrongGroup
		}
		firstAttempt = false
		time.Sleep(10 * time.Millisecond)
	}
}

func (ck *Clerk) FreezeShard(s shardcfg.Tshid, num shardcfg.Tnum) ([]byte, rpc.Err) {
	req := ClerkRequest{
		Args:    shardrpc.FreezeShardArgs{Shard: s, Num: num},
		ClerkId: ck.id,
		SeqNum:  ck.nextSeqNum,
	}
	ck.nextSeqNum++

	for {
		n := len(ck.servers)
		for i := range n {
			leaderGuess := (ck.leader + i) % n
			reply := shardrpc.FreezeShardReply{}
			ok := ck.clnt.Call(ck.servers[leaderGuess], "KVServer.FreezeShard", &req, &reply)
			if ok && reply.Err != rpc.ErrWrongLeader {
				ck.leader = leaderGuess
				return reply.State, reply.Err
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (ck *Clerk) InstallShard(s shardcfg.Tshid, state []byte, num shardcfg.Tnum) rpc.Err {
	req := ClerkRequest{
		Args:    shardrpc.InstallShardArgs{Shard: s, State: state, Num: num},
		ClerkId: ck.id,
		SeqNum:  ck.nextSeqNum,
	}
	ck.nextSeqNum++

	for {
		n := len(ck.servers)
		for i := range n {
			leaderGuess := (ck.leader + i) % n
			reply := shardrpc.InstallShardReply{}
			ok := ck.clnt.Call(ck.servers[leaderGuess], "KVServer.InstallShard", &req, &reply)
			if ok && reply.Err != rpc.ErrWrongLeader {
				ck.leader = leaderGuess
				return reply.Err
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (ck *Clerk) DeleteShard(s shardcfg.Tshid, num shardcfg.Tnum) rpc.Err {
	req := ClerkRequest{
		Args:    shardrpc.DeleteShardArgs{Shard: s, Num: num},
		ClerkId: ck.id,
		SeqNum:  ck.nextSeqNum,
	}
	ck.nextSeqNum++

	for {
		n := len(ck.servers)
		for i := range n {
			leaderGuess := (ck.leader + i) % n
			reply := shardrpc.DeleteShardReply{}
			ok := ck.clnt.Call(ck.servers[leaderGuess], "KVServer.DeleteShard", &req, &reply)
			if ok && reply.Err != rpc.ErrWrongLeader {
				ck.leader = leaderGuess
				return reply.Err
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
}
