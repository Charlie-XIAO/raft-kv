package tester

import (
	crand "crypto/rand"
	"encoding/base64"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"6.5840/labrpc"
)

const GRP0 = 0

type Config struct {
	*Clnts                  // The clnts in the test
	*Groups                 // The server groups in the test
	t       *testing.T      // The test
	net     *labrpc.Network // The network shared by clnts and servers
	start   time.Time       // Time at which make_config() was called
	t0      time.Time       // Time at which test_test.go called cfg.begin()
	rpcs0   int             // rpcTotal() at start of test
	ops     int32           // The number of clerk get/put/append method calls
}

func MakeConfig(t *testing.T, n int, reliable bool, mks FstartServer) *Config {
	ncpu_once.Do(func() {
		if runtime.NumCPU() < 2 {
			fmt.Printf("warning: only one CPU, which may conceal locking bugs\n")
		}
	})
	runtime.GOMAXPROCS(4)
	cfg := &Config{}
	cfg.t = t
	cfg.net = labrpc.MakeNetwork()
	cfg.Groups = newGroups(cfg.net)
	cfg.MakeGroupStart(GRP0, n, mks)
	cfg.Clnts = makeClnts(cfg.net)
	cfg.start = time.Now()

	cfg.net.Reliable(reliable)

	return cfg
}

func (cfg *Config) SetReliable(reliable bool) {
	cfg.net.Reliable(reliable)
}

func (cfg *Config) IsReliable() bool {
	return cfg.net.IsReliable()
}

func (cfg *Config) SetLongReordering(longrel bool) {
	cfg.net.LongReordering(longrel)
}

func (cfg *Config) SetLongDelays(longdel bool) {
	cfg.net.LongDelays(longdel)
}

func (cfg *Config) Group(gid Tgid) *ServerGrp {
	return cfg.lookupGroup(gid)
}

func (cfg *Config) Cleanup() {
	cfg.Clnts.cleanup()
	cfg.Groups.cleanup()
	cfg.net.Cleanup()
	if cfg.t.Failed() {
		annotation.cleanup(true, "test failed")
	} else {
		annotation.cleanup(false, "test passed")
	}
	cfg.CheckTimeout()
}

func (cfg *Config) MakeGroupStart(gid Tgid, nsrv int, mks FstartServer) {
	cfg.MakeGroup(gid, nsrv, mks)
	cfg.Group(gid).StartServers()
}

func (cfg *Config) ExitGroup(gid Tgid) {
	cfg.Group(gid).Shutdown()
	cfg.Groups.delete(gid)
}

var ncpu_once sync.Once

func (cfg *Config) RpcTotal() int {
	return cfg.net.GetTotalCount()
}

func (cfg *Config) BytesTotal() int64 {
	return cfg.net.GetTotalBytes()
}

// Start a Test. Print the Test message.
func (cfg *Config) Begin(description string) {
	rel := "reliable"
	if !cfg.net.IsReliable() {
		rel = "unreliable"
	}
	fmt.Printf("%s (%s network)...\n", description, rel)
	cfg.t0 = time.Now()
	cfg.rpcs0 = cfg.RpcTotal()
	atomic.StoreInt32(&cfg.ops, 0)
}

func (cfg *Config) Op() {
	atomic.AddInt32(&cfg.ops, 1)
}

// End a Test. The fact that we got here means there was no failure. Print the
// Passed message and some performance numbers.
func (cfg *Config) End() {
	cfg.CheckTimeout()
	if !cfg.t.Failed() {
		t := time.Since(cfg.t0).Seconds()  // Real time
		npeers := cfg.Group(GRP0).N()      // Number of Raft peers
		nrpc := cfg.RpcTotal() - cfg.rpcs0 // Number of RPC sends
		ops := atomic.LoadInt32(&cfg.ops)  // Number of clerk Get/Put/... calls

		fmt.Printf("  ... Passed --")
		fmt.Printf("  time %4.1fs #peers %d #RPCs %5d #Ops %4d\n", t, npeers, nrpc, ops)
	}
}

func (cfg *Config) Fatalf(format string, args ...any) {
	const maxStackLen = 50
	fmt.Printf("Fatal: ")
	fmt.Printf(format, args...)
	fmt.Println("")
	var pc [maxStackLen]uintptr
	// Skip two extra frames to account for this function and runtime.Callers
	// itself
	n := runtime.Callers(2, pc[:])
	if n == 0 {
		panic("testing: zero callers found")
	}
	frames := runtime.CallersFrames(pc[:n])
	var frame runtime.Frame
	for more := true; more; {
		frame, more = frames.Next()
		// Print only frames in our test files
		if strings.Contains(frame.File, "test.go") {
			fmt.Printf("        %v:%d\n", frame.File, frame.Line)
		}
	}
	cfg.t.FailNow()
}

func Randstring(n int) string {
	b := make([]byte, 2*n)
	crand.Read(b)
	s := base64.URLEncoding.EncodeToString(b)
	return s[0:n]
}

func (cfg *Config) CheckTimeout() {
	// Enforce a two minute real-time limit on each test
	if !cfg.t.Failed() && time.Since(cfg.start) > 120*time.Second {
		cfg.t.Fatal("test took longer than 120 seconds")
	}
}
