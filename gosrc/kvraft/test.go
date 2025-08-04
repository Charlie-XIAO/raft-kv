package kvraft

import (
	"testing"

	"6.5840/kvtest"
	"6.5840/labrpc"
	"6.5840/tester"
)

type Test struct {
	t *testing.T
	*kvtest.Test
	part         string
	nclients     int
	nservers     int
	crash        bool
	partitions   bool
	maxRaftState int
	randomKeys   bool
}

const Gid = tester.GRP0

func MakeTest(t *testing.T, part string, nclients, nservers int, reliable bool, crash bool, partitions bool, maxRaftState int, randomKeys bool) *Test {
	ts := &Test{
		t:            t,
		part:         part,
		nclients:     nclients,
		nservers:     nservers,
		crash:        crash,
		partitions:   partitions,
		maxRaftState: maxRaftState,
		randomKeys:   randomKeys,
	}
	cfg := tester.MakeConfig(t, nservers, reliable, ts.StartKVServer)
	ts.Test = kvtest.MakeTest(t, cfg, randomKeys, ts)
	ts.Begin(ts.makeTitle())
	return ts
}

func (ts *Test) StartKVServer(servers []*labrpc.ClientEnd, gid tester.Tgid, me int, persister *tester.Persister) []tester.IService {
	return StartKVServer(servers, gid, me, persister, ts.maxRaftState)

}

func (ts *Test) MakeClerk() kvtest.IKVClerk {
	clnt := ts.Config.MakeClient()
	ck := MakeClerk(clnt, ts.Group(Gid).SrvNames())
	return &kvtest.TestClerk{IKVClerk: ck, Clnt: clnt}
}

func (ts *Test) DeleteClerk(ck kvtest.IKVClerk) {
	tck := ck.(*kvtest.TestClerk)
	ts.DeleteClient(tck.Clnt)
}

func (ts *Test) MakeClerkTo(to []int) kvtest.IKVClerk {
	ns := ts.Config.Group(Gid).SrvNamesTo(to)
	clnt := ts.Config.MakeClientTo(ns)
	ck := MakeClerk(clnt, ts.Group(Gid).SrvNames())
	return &kvtest.TestClerk{IKVClerk: ck, Clnt: clnt}
}

func (ts *Test) makeTitle() string {
	title := "Test: "
	if ts.crash {
		title = title + "restarts, "
	}
	if ts.partitions {
		title = title + "partitions, "
	}
	if ts.maxRaftState != -1 {
		title = title + "snapshots, "
	}
	if ts.randomKeys {
		title = title + "random keys, "
	}
	if ts.nclients > 1 {
		title = title + "many clients"
	} else {
		title = title + "one client"
	}
	title = title + " (" + ts.part + ")" // 4A, 4B, 4C
	return title
}
