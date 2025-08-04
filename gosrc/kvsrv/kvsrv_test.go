package kvsrv

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	"6.5840/kvsrv/rpc"
	"6.5840/kvtest"
)

// Test Put with a single client and a reliable network.
func TestReliablePut(t *testing.T) {
	const Val = "6.5840"
	const Ver = 0

	ts := MakeTestKV(t, true)
	defer ts.Cleanup()

	ts.Begin("One client and reliable Put")

	ck := ts.MakeClerk()
	if err := ck.Put("k", Val, Ver); err != rpc.OK {
		t.Fatalf("Put err %v", err)
	}

	if val, ver, err := ck.Get("k"); err != rpc.OK {
		t.Fatalf("Get err %v; expected OK", err)
	} else if val != Val {
		t.Fatalf("Get value err %v; expected %v", val, Val)
	} else if ver != Ver+1 {
		t.Fatalf("Get wrong version %v; expected %v", ver, Ver+1)
	}

	if err := ck.Put("k", Val, 0); err != rpc.ErrVersion {
		t.Fatalf("expected Put to fail with ErrVersion; got err=%v", err)
	}

	if err := ck.Put("y", Val, rpc.Tversion(1)); err != rpc.ErrNoKey {
		t.Fatalf("expected Put to fail with ErrNoKey; got err=%v", err)
	}

	if _, _, err := ck.Get("y"); err != rpc.ErrNoKey {
		t.Fatalf("expected Get to fail with ErrNoKey; got err=%v", err)
	}
}

func TestReliableRange(t *testing.T) {
	ts := MakeTestKV(t, true)
	defer ts.Cleanup()

	ts.Begin("Basic Range scan")

	ck := ts.MakeClerk()

	// Insert a handful of keys in non-sorted order
	keys := []string{"m", "a", "z", "b", "x"}
	for _, k := range keys {
		v := "val_" + k
		if err := ck.Put(k, v, 0); err != rpc.OK {
			t.Fatalf("Put(%q) got err %v; want OK", k, err)
		}
	}

	// Scan the subrange [a, m]
	got, err := ck.Range("a", "m")
	if err != rpc.OK {
		t.Fatalf("Range(a,m) err = %v; want OK", err)
	}
	wantKeys := []string{"a", "b", "m"}
	if len(got) != len(wantKeys) {
		t.Fatalf("Range(a,m) returned %d items; want %d", len(got), len(wantKeys))
	}
	for i, p := range got {
		if p.Key != wantKeys[i] {
			t.Errorf("  item %d key = %q; want %q", i, p.Key, wantKeys[i])
		}
		wantVal := "val_" + p.Key
		if p.Value != wantVal {
			t.Errorf("  item %d value = %q; want %q", i, p.Value, wantVal)
		}
		if p.Version != 1 {
			t.Errorf("  item %d version = %d; want 1", i, p.Version)
		}
	}

	// Scan a range with no keys, empty slice but OK
	empty, err2 := ck.Range("c", "c")
	if err2 != rpc.OK {
		t.Fatalf("Range(c,c) err = %v; want OK", err2)
	}
	if len(empty) != 0 {
		t.Fatalf("Range(c,c) returned %d items; want 0", len(empty))
	}
}

func TestReliableRangePerformance(t *testing.T) {
	const N = 10000

	ts := MakeTestKV(t, true)
	defer ts.Cleanup()
	ts.Begin("Range vs Get performance")

	ck := ts.MakeClerk()

	// Populate N keys
	for i := 0; i < N; i++ {
		key := fmt.Sprintf("%06d", i)
		if err := ck.Put(key, "v"+key, 0); err != rpc.OK {
			t.Fatalf("Put(%q) error: %v", key, err)
		}
	}

	// Measure doing N individual Gets
	t0 := time.Now()
	for i := 0; i < N; i++ {
		key := fmt.Sprintf("%06d", i)
		if _, _, err := ck.Get(key); err != rpc.OK {
			t.Fatalf("Get(%q) error: %v", key, err)
		}
	}
	durGets := time.Since(t0)

	// Measure one Range covering all N keys
	t0 = time.Now()
	kvs, err := ck.Range("000000", fmt.Sprintf("%06d", N-1))
	if err != rpc.OK {
		t.Fatalf("Range error: %v", err)
	}
	if len(kvs) != N {
		t.Fatalf("Range returned %d entries; want %d", len(kvs), N)
	}
	durRange := time.Since(t0)

	t.Logf("  %d individual Gets took %v", N, durGets)
	t.Logf("  1 Range of %d keys   took %v", N, durRange)

	// Rough check: Range should be strictly faster than N Gets
	if durRange >= durGets {
		t.Fatalf("Range (%v) not faster than %d×Get (%v)", durRange, N, durGets)
	}
}

// Many clients putting on same key.
func TestPutConcurrentReliable(t *testing.T) {
	const (
		PORCUPINETIME = 10 * time.Second
		NCLNT         = 10
		NSEC          = 1
	)

	ts := MakeTestKV(t, true)
	defer ts.Cleanup()

	ts.Begin("Test: many clients racing to put values to the same key")

	rs := ts.SpawnClientsAndWait(NCLNT, NSEC*time.Second, func(me int, ck kvtest.IKVClerk, done chan struct{}) kvtest.ClntRes {
		return ts.OneClientPut(me, ck, []string{"k"}, done)
	})
	ck := ts.MakeClerk()
	ts.CheckPutConcurrent(ck, "k", rs, &kvtest.ClntRes{}, ts.IsReliable())
	ts.CheckPorcupineT(PORCUPINETIME)
}

// Check if memory used on server is reasonable.
func TestMemPutManyClientsReliable(t *testing.T) {
	const (
		NCLIENT = 100_000
		MEM     = 1000
	)

	ts := MakeTestKV(t, true)
	defer ts.Cleanup()

	v := kvtest.RandValue(MEM)

	cks := make([]kvtest.IKVClerk, NCLIENT)
	for i := range cks {
		cks[i] = ts.MakeClerk()
	}

	// Force allocation of ends for server in each client
	for i := 0; i < NCLIENT; i++ {
		if err := cks[i].Put("k", "", 1); err != rpc.ErrNoKey {
			t.Fatalf("Put failed %v", err)
		}
	}

	ts.Begin("Test: memory use many put clients")

	// Allow threads started by labrpc to start
	time.Sleep(1 * time.Second)

	runtime.GC()
	runtime.GC()

	var st runtime.MemStats
	runtime.ReadMemStats(&st)
	m0 := st.HeapAlloc

	for i := 0; i < NCLIENT; i++ {
		if err := cks[i].Put("k", v, rpc.Tversion(i)); err != rpc.OK {
			t.Fatalf("Put failed %v", err)
		}
	}

	runtime.GC()
	time.Sleep(1 * time.Second)
	runtime.GC()

	runtime.ReadMemStats(&st)
	m1 := st.HeapAlloc
	f := (float64(m1) - float64(m0)) / NCLIENT
	if m1 > m0+(NCLIENT*200) {
		t.Fatalf("error: server using too much memory %d %d (%.2f per client)\n", m0, m1, f)
	}
}

// Test with one client and unreliable network. If Clerk.Put returns ErrMaybe,
// the Put must have happened, since the test uses only one client.
func TestUnreliableNet(t *testing.T) {
	const NTRY = 100

	ts := MakeTestKV(t, false)
	defer ts.Cleanup()

	ts.Begin("One client")

	ck := ts.MakeClerk()

	retried := false
	for try := 0; try < NTRY; try++ {
		for i := 0; true; i++ {
			if err := ts.PutJson(ck, "k", i, rpc.Tversion(try), 0); err != rpc.ErrMaybe {
				if i > 0 && err != rpc.ErrVersion {
					t.Fatalf("Put shouldn't have happen more than once %v", err)
				}
				break
			}
			// Try put again; it should fail with ErrVersion
			retried = true
		}
		v := 0
		if ver := ts.GetJson(ck, "k", 0, &v); ver != rpc.Tversion(try+1) {
			t.Fatalf("Wrong version %d expect %d", ver, try+1)
		}
		if v != 0 {
			t.Fatalf("Wrong value %d expect %d", v, 0)
		}
	}
	if !retried {
		t.Fatalf("Clerk.Put never returned ErrMaybe")
	}

	ts.CheckPorcupine()
}
