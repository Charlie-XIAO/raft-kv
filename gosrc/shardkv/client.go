package shardkv

import (
	"time"

	"6.5840/kvsrv/rpc"
	"6.5840/kvtest"
	"6.5840/shardkv/shardcfg"
	"6.5840/shardkv/shardctrler"
	"6.5840/shardkv/shardgrp"
	"6.5840/tester"
)

// The clerk structure that talks to the sharded K/V service.
//
// It uses the shard controller to query for the current configuration and find
// the assignment of shards (keys) to groups, and then talks to the group that
// holds the key's shard.
type Clerk struct {
	clnt *tester.Clnt
	sck  *shardctrler.ShardCtrler
}

// Create a new clerk.
func MakeClerk(clnt *tester.Clnt, sck *shardctrler.ShardCtrler) kvtest.IKVClerk {
	ck := Clerk{clnt: clnt, sck: sck}
	return &ck
}

// Fetch the current value and version for a key.
//
// This method looks up the shard group responsible for the key using the
// shard controller, and then queries that group for the result. See the Get
// method in the shardgrp client for more details.
func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	sh := shardcfg.Key2Shard(key)
	for {
		cfg := ck.sck.Query()
		_, servers, ok := cfg.GidServers(sh)
		if !ok {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		grp := shardgrp.MakeClerk(ck.clnt, servers)
		v, ver, err := grp.Get(key)
		if err == rpc.ErrWrongGroup {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		return v, ver, err
	}
}

// Fetch the values and versions for a range of keys.
func (ck *Clerk) Range(start, end string) ([]rpc.KVPair, rpc.Err) {
	sh := shardcfg.Key2Shard(start)
	for {
		cfg := ck.sck.Query()
		_, servers, ok := cfg.GidServers(sh)
		if !ok {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		grp := shardgrp.MakeClerk(ck.clnt, servers)
		pairs, err := grp.Range(start, end)
		if err == rpc.ErrWrongGroup {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		return pairs, err
	}
}

// Update or install the value for a key.
//
// This method looks up the shard group responsible for the key using the
// shard controller, and then sends the update to that group. See the Put
// method in the shardgrp client for more details. Note that if the shard group
// reports ErrVersion on a retried attempt, this returns ErrMaybe, because an
// earlier put operation might have been processed by another shard group
// successfully but the response was lost, and the clerk does not know if the
// put operation was performed or not.
func (ck *Clerk) Put(key string, value string, version rpc.Tversion) rpc.Err {
	sh := shardcfg.Key2Shard(key)
	firstAttempt := true
	for {
		cfg := ck.sck.Query()
		_, servers, ok := cfg.GidServers(sh)
		if !ok {
			firstAttempt = false
			time.Sleep(10 * time.Millisecond)
			continue
		}
		grp := shardgrp.MakeClerk(ck.clnt, servers)
		err := grp.Put(key, value, version)
		if err == rpc.ErrWrongGroup {
			firstAttempt = false
			time.Sleep(10 * time.Millisecond)
			continue
		}
		if err == rpc.ErrVersion && !firstAttempt {
			return rpc.ErrMaybe
		}
		return err
	}
}
