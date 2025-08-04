// State management utilities for Raft.

package raft

import (
	"bytes"
	"fmt"
	"log"
	"math/rand"
	"sync/atomic"
	"time"

	"6.5840/labgob"
)

// Raft roles: follower, candidate, or leader.
type RaftRole int

const (
	Follower  RaftRole = iota // Follower role
	Candidate                 // Candidate role
	Leader                    // Leader role
)

// A single log entry.
type LogEntry struct {
	Command interface{} // Command for state machine
	Term    int         // Term when entry was received by leader
	Index   int         // Index of this log entry
}

func (entry LogEntry) String() string {
	return fmt.Sprintf("%d/%d:%.20s",
		entry.Index, entry.Term, fmt.Sprintf("%v", entry.Command))
}

// Persistent states for Raft.
type RaftPersistentState struct {
	currentTerm int
	votedFor    int
	logEntries  []LogEntry

	/* Snapshot states */

	snapshot                  []byte
	snapshotLastIncludedIndex int
	snapshotLastIncludedTerm  int
	logOffset                 int // logEntries[index-logOffset].Index == index
}

// Persist Raft's persistent state to stable storage.
//
// This method should be called before responding to RPCs (see persistent state
// on all servers), and must have lock held.
func (rf *Raft) persist() {
	writer := new(bytes.Buffer)
	encoder := labgob.NewEncoder(writer)

	encoder.Encode(rf.p.currentTerm)
	encoder.Encode(rf.p.votedFor)
	encoder.Encode(rf.p.logEntries)
	encoder.Encode(rf.p.snapshotLastIncludedIndex)
	encoder.Encode(rf.p.snapshotLastIncludedTerm)
	encoder.Encode(rf.p.logOffset)

	data := writer.Bytes()
	rf.persister.Save(data, rf.p.snapshot)
}

// Restore presisted state from stable storage.
//
// This method should be called only when initializing the Raft server.
func (rf *Raft) readPersisted() {
	data := rf.persister.ReadRaftState()
	if len(data) < 1 {
		return
	}
	reader := bytes.NewBuffer(data)
	decoder := labgob.NewDecoder(reader)

	var currentTerm int
	var votedFor int
	var logEntries []LogEntry
	var snapshotLastIncludedIndex int
	var snapshotLastIncludedTerm int
	var logOffset int

	if decoder.Decode(&currentTerm) != nil ||
		decoder.Decode(&votedFor) != nil ||
		decoder.Decode(&logEntries) != nil ||
		decoder.Decode(&snapshotLastIncludedIndex) != nil ||
		decoder.Decode(&snapshotLastIncludedTerm) != nil ||
		decoder.Decode(&logOffset) != nil {
		log.Fatalln("Failed to decode persisted state")
		return
	}

	rf.p.snapshot = rf.persister.ReadSnapshot()

	rf.p.currentTerm = currentTerm
	rf.p.votedFor = votedFor
	rf.p.logEntries = logEntries
	rf.p.snapshotLastIncludedIndex = snapshotLastIncludedIndex
	rf.p.snapshotLastIncludedTerm = snapshotLastIncludedTerm
	rf.p.logOffset = logOffset

	rf.commitIndex = rf.p.logOffset
	rf.lastApplied = rf.p.logOffset
}

// Reinitialize volatile states on leaders.
//
// This method should be called when a server becomes leader after election (see
// volatile state on leaders), and must have lock held.
func reinitLeaderStates(rf *Raft) {
	nextIndex := rf.lastLogEntry().Index + 1
	for i := range rf.peers {
		rf.nextIndex[i] = nextIndex
		rf.matchIndex[i] = 0
	}
}

// Check if this Raft server has been killed.
//
// The tester does not halt goroutines created by Raft after each test, but it
// does call the Kill method. Hence any long-running goroutine should call this
// method to check whether it should stop.
func (rf *Raft) killed() bool {
	dead := atomic.LoadInt32(&rf.dead)
	return dead == 1
}

// Reset the election timeout.
//
// The election timeout is randomized between 200-1400 ms. This is chosen
// because election timeouts need to be considerably larger than the heartbeat
// (about 4x), but not so large that it causes unnecessary delays in the system.
func (rf *Raft) resetElectionTimeout() {
	ms := 200 + rand.Int63()%1200
	rf.electionTimeout = time.Now().Add(time.Duration(ms) * time.Millisecond)
}

// Update current term if given term is higher and convert to follower.
//
// This method must have lock held.
func (rf *Raft) maybeUpdateTerm(term int) {
	if term > rf.p.currentTerm {
		rf.p.currentTerm = term
		rf.p.votedFor = -1
		rf.persist()
		rf.role = Follower
		rf.logln("Become follower")
	}
}

// Get the log entry at given index.
//
// This method must have lock held.
func (rf *Raft) logEntryAt(index int) LogEntry {
	return rf.p.logEntries[index-rf.p.logOffset]
}

// Get the last log entry.
//
// This method must have lock held.
func (rf *Raft) lastLogEntry() LogEntry {
	return rf.p.logEntries[len(rf.p.logEntries)-1]
}

// Get the log entries before given index (exclusive).
//
// This method must have lock held.
func (rf *Raft) logEntriesBefore(index int) []LogEntry {
	return rf.p.logEntries[:index-rf.p.logOffset]
}

// Get the log entries after given index (inclusive).
//
// This method must have lock held.
func (rf *Raft) logEntriesAfter(index int) []LogEntry {
	return rf.p.logEntries[index-rf.p.logOffset:]
}
