package shardctrler

import (
	"log"
	"math/rand"
	"time"

	"6.5840/kvsrv"
	"6.5840/kvsrv/rpc"
	"6.5840/kvtest"
	"6.5840/shardkv/shardcfg"
	"6.5840/shardkv/shardgrp"
	"6.5840/tester"
)

const (
	CURR_CONFIG_KEY = "__shardctrler_curr_config__"
	NEXT_CONFIG_KEY = "__shardctrler_next_config__"
)

type ShardCtrler struct {
	clnt *tester.Clnt
	kvtest.IKVClerk
	id int32
}

func MakeShardCtrler(clnt *tester.Clnt) *ShardCtrler {
	sck := ShardCtrler{clnt: clnt, id: rand.Int31()}
	srv := tester.ServerName(tester.GRP0, 0)
	sck.IKVClerk = kvsrv.MakeClerk(clnt, srv)
	return &sck
}

func (sck *ShardCtrler) InitController() {
	currData, currVer, currErr := sck.IKVClerk.Get(CURR_CONFIG_KEY)
	if currErr != rpc.OK {
		log.Fatalf("[%d] InitController: Get(curr) failed: %v", sck.id, currErr)
	}
	nextData, nextVer, nextErr := sck.IKVClerk.Get(NEXT_CONFIG_KEY)
	if nextErr != rpc.OK || nextData == "" {
		return
	}

	// Clear stale pending if any
	currCfg := shardcfg.FromString(currData)
	nextCfg := shardcfg.FromString(nextData)
	if nextCfg.Num <= currCfg.Num {
		for {
			err := sck.IKVClerk.Put(NEXT_CONFIG_KEY, "", nextVer)
			if err == rpc.OK || err == rpc.ErrVersion {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		return
	}

	sck.moveShards(currCfg, nextCfg)

	// Commit new current
	for {
		err := sck.IKVClerk.Put(CURR_CONFIG_KEY, nextData, currVer)
		if err == rpc.OK || err == rpc.ErrVersion {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Clear next
	for {
		err := sck.IKVClerk.Put(NEXT_CONFIG_KEY, "", nextVer)
		if err == rpc.OK || err == rpc.ErrVersion {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (sck *ShardCtrler) InitConfig(cfg *shardcfg.ShardConfig) {
	data := cfg.String()
	for {
		if sck.IKVClerk.Put(CURR_CONFIG_KEY, data, 0) == rpc.OK {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	for {
		if sck.IKVClerk.Put(NEXT_CONFIG_KEY, "", 0) == rpc.OK {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (sck *ShardCtrler) ChangeConfigTo(newCfg *shardcfg.ShardConfig) {
	newData := newCfg.String()
	for {
		oldNext, nextVer, gerr := sck.IKVClerk.Get(NEXT_CONFIG_KEY)
		if gerr != rpc.OK {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		if oldNext != "" {
			pending := shardcfg.FromString(oldNext)
			currData, _, cverr := sck.IKVClerk.Get(CURR_CONFIG_KEY)
			if cverr != rpc.OK {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			curr := shardcfg.FromString(currData)

			if pending.Num <= curr.Num {
				_ = sck.IKVClerk.Put(NEXT_CONFIG_KEY, "", nextVer)
				time.Sleep(10 * time.Millisecond)
				continue
			}
			if oldNext == newData {
				break
			}
			time.Sleep(10 * time.Millisecond)
			continue
		}

		perr := sck.IKVClerk.Put(NEXT_CONFIG_KEY, newData, nextVer)
		if perr == rpc.OK {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	currData, currVer, cerr := sck.IKVClerk.Get(CURR_CONFIG_KEY)
	if cerr != rpc.OK {
		log.Fatalf("[%d] ChangeConfigTo: Get(curr) failed: %v", sck.id, cerr)
	}
	currCfg := shardcfg.FromString(currData)
	if newCfg.Num <= currCfg.Num {
		for {
			_, clearVer, gerr := sck.IKVClerk.Get(NEXT_CONFIG_KEY)
			if gerr != rpc.OK {
				log.Fatalf("[%d] ChangeConfigTo: Get(NEXT) for clear failed: %v", sck.id, gerr)
			}
			err := sck.IKVClerk.Put(NEXT_CONFIG_KEY, "", clearVer)
			if err == rpc.OK || err == rpc.ErrVersion {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		return
	}

	sck.moveShards(currCfg, newCfg)

	for {
		err := sck.IKVClerk.Put(CURR_CONFIG_KEY, newData, currVer)
		if err == rpc.OK || err == rpc.ErrVersion {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	for {
		_, clearVer, gerr := sck.IKVClerk.Get(NEXT_CONFIG_KEY)
		if gerr != rpc.OK {
			log.Fatalf("[%d] ChangeConfigTo: Get(NEXT) for clear failed: %v", sck.id, gerr)
		}
		err := sck.IKVClerk.Put(NEXT_CONFIG_KEY, "", clearVer)
		if err == rpc.OK || err == rpc.ErrVersion {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (sck *ShardCtrler) Query() *shardcfg.ShardConfig {
	data, _, err := sck.IKVClerk.Get(CURR_CONFIG_KEY)
	if err != rpc.OK {
		log.Fatalf("[%d] Query: Get(curr) failed: %v", sck.id, err)
	}
	return shardcfg.FromString(data)
}

func (sck *ShardCtrler) moveShards(oldCfg, newCfg *shardcfg.ShardConfig) {
	for s := shardcfg.Tshid(0); s < shardcfg.NShards; s++ {
		oldGid, oldServers, _ := oldCfg.GidServers(s)
		newGid, newServers, _ := newCfg.GidServers(s)
		if oldGid == newGid {
			continue
		}

		oldCk := shardgrp.MakeClerk(sck.clnt, oldServers)
		newCk := shardgrp.MakeClerk(sck.clnt, newServers)
		var state []byte
		for {
			st, ferr := oldCk.FreezeShard(s, newCfg.Num)
			if ferr == rpc.OK {
				state = st
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		for {
			err := newCk.InstallShard(s, state, newCfg.Num)
			if err == rpc.OK {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		for {
			err := oldCk.DeleteShard(s, newCfg.Num)
			if err == rpc.OK {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}
