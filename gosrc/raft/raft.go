// The server that implements the Raft interface as defined in raftapi/raft.go.
// The server can be created with the Make function.

package raft

import (
	"fmt"
	"log"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"6.5840/labrpc"
	"6.5840/raftapi"
	tester "6.5840/tester"
)

// A Raft server structure.
type Raft struct {
	mu        sync.Mutex          // Protects shared access to this peer's states
	persister *tester.Persister   // Holds this peer's persisted states
	peers     []*labrpc.ClientEnd // RPC endpoints of all peers
	me        int                 // This peer's index in peers
	dead      int32               // Whether this peer has been killed
	p         RaftPersistentState // Persistent states for Raft

	/* Volatile states on all servers */

	commitIndex int // Index of highest log entry known to be committed
	lastApplied int // Index of highest log entry applied to state machine

	/* Volatile states on leaders */

	nextIndex  []int // Index of the next log entry to send to each server
	matchIndex []int // Index of highest log entry known to be replicated on each server

	/* Other states */

	role            RaftRole              // Current role of this peer
	applyCh         chan raftapi.ApplyMsg // Channel to send ApplyMsg
	applyCond       *sync.Cond            // Condition variable for applyCh
	electionTimeout time.Time             // Time when election timeout occurs
	logger          *log.Logger           // Logger for this peer
	viz             bool                  // Whether to visualize logs in Porcupine
}

// Start a new agreement on a command to be appended to the log.
//
// This method returns the index that the command will appear at if it is ever
// committed, the current term, and whether this server believes it is the
// leader. If this server is not the leader, it will immediately return -1, the
// current term, and false. Otherwise, it will try to replicate the command to
// the followers and return the index of the new log entry, the current term,
// and true.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.role != Leader {
		return -1, rf.p.currentTerm, false
	}
	index := rf.handleClientCommand(command)
	return index, rf.p.currentTerm, true
}

// Return the current term and whether this server believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.p.currentTerm, rf.role == Leader
}

// Trim the log as much as possible.
//
// This method is called by the service to inform Raft that it has created a
// snapshot that has all info up to and including the given index. This means
// the service no longer needs the log through (and including) that index.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if index <= rf.p.snapshotLastIncludedIndex {
		return
	}

	lastIncludedEntry := rf.logEntryAt(index)
	rf.p.snapshot = snapshot
	rf.p.snapshotLastIncludedIndex = lastIncludedEntry.Index
	rf.p.snapshotLastIncludedTerm = lastIncludedEntry.Term
	// Though we should discard all entries before and including index, we
	// actually keep the entry at index which makes it easier to determine what
	// the previous log entry is
	rf.p.logEntries = rf.logEntriesAfter(index)
	rf.p.logOffset = index
	rf.persist()
}

// Return the number of bytes of the persistent state.
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}

// Kill this Raft server.
//
// The tester calls this method after each test.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.applyCond.Signal() // Wake up the applier so it can exit
}

// Raft ticker goroutine for handling periodic tasks.
//
// This is responsible for sending heartbeats to followers and starting
// elections when election timeout occurs.
func (rf *Raft) ticker() {
	for !rf.killed() {
		rf.mu.Lock()
		switch rf.role {
		case Leader:
			// Rule 1 for leaders
			// Upon election: send initial empty AppendEntries RPCs (heartbeats)
			// to each server; repeat during idle periods to prevent election
			// timeouts (S5.2)
			rf.heartbeat()
		case Follower, Candidate:
			rf.maybeStartElection()
		}
		rf.mu.Unlock()

		// Pause for a random amount of time 50-350 ms
		ms := 50 + rand.Int63()%300
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

// Raft applier goroutine for applying committed log entries to state machine.
//
// Whenever applyCond is signaled, this goroutine will apply a committed log
// entry to the state machine if it satisfies the rule, otherwise it will wait
// for the signal again.
func (rf *Raft) applier() {
	// We lock the whole for loop; note that we will unlock the mutex when
	// applying the message, and waiting for the condition variable will also
	// automatically unlock the mutex and suspend this goroutine, so this will
	// not hold the lock for a long time
	rf.mu.Lock()
	defer rf.mu.Unlock()

applierLoop:
	for !rf.killed() {
		// Rule 1 for all servers
		// If commitIndex > lastApplied: increment lastApplied, apply
		// log[lastApplied] to state machine (S5.3)
		for rf.commitIndex > rf.lastApplied {
			if rf.killed() {
				break applierLoop
			}
			rf.lastApplied++
			message := raftapi.ApplyMsg{
				CommandValid: true,
				Command:      rf.logEntryAt(rf.lastApplied).Command,
				CommandIndex: rf.lastApplied,
			}
			rf.mu.Unlock()
			rf.applyCh <- message
			rf.mu.Lock()
			rf.logf("-> %.20s (@%d)\n",
				fmt.Sprintf("%v", message.Command), message.CommandIndex)
		}
		rf.applyCond.Wait()
	}

	close(rf.applyCh)
}

// Create a new Raft server, called by tester or service.
//
// The peers array contains the ports of all the Raft servers (including this
// one), where this server's port is peers[me]. The peers array of all the
// servers have the same order. The persister is a place for this server to save
// its persistent state, and also initially holds the most recently saved state,
// if any. The applyCh is a channel on which the tester or service expects Raft
// to send ApplyMsg.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	p := RaftPersistentState{
		currentTerm:               0,
		votedFor:                  -1,
		logEntries:                make([]LogEntry, 1),
		snapshot:                  nil,
		snapshotLastIncludedIndex: 0,
		snapshotLastIncludedTerm:  0,
		logOffset:                 0,
	}
	p.logEntries[0] = LogEntry{Term: 0, Index: 0} // Dummy entry

	rf := Raft{
		persister:   persister,
		peers:       peers,
		me:          me,
		dead:        0,
		p:           p,
		commitIndex: 0,
		lastApplied: 0,
		nextIndex:   make([]int, len(peers)),
		matchIndex:  make([]int, len(peers)),
		role:        Follower,
		applyCh:     applyCh,
	}

	rf.applyCond = sync.NewCond(&rf.mu)
	rf.initLogger()
	rf.readPersisted()
	rf.resetElectionTimeout()
	go rf.ticker()
	go rf.applier()

	rf.logln("Started")
	return &rf
}
