// RequestVote RPC definition, handler, and related methods.

package raft

import (
	"fmt"
	"sync/atomic"
	"time"

	tester "6.5840/tester"
)

// RequestVote RPC arguments.
type RequestVoteArgs struct {
	Term         int // Candidate's term
	CandidateId  int // Candidate requesting vote
	LastLogIndex int // Index of candidate's last log entry, -1 if empty
	LastLogTerm  int // Term of candidate's last log entry, 0 if empty
}

// RequestVote RPC reply.
type RequestVoteReply struct {
	Term        int  // Current term for candidate to update itself
	VoteGranted bool // Whether candidate received vote
}

// Wrapper around Call("Raft.RequestVote").
func (rf *Raft) callRequestVote(peerId int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	if !rf.viz {
		return rf.peers[peerId].Call("Raft.RequestVote", args, reply)
	}

	success := rf.peers[peerId].Call("Raft.RequestVote", args, reply)
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if !success {
		tester.AnnotatePointColor("RPC",
			fmt.Sprintf("%s(%d X %d)", "🗳️", rf.me, peerId),
			"Unreachable", tester.COLOR_FAILURE)
		return false
	}

	color := tester.COLOR_SUCCESS
	if !reply.VoteGranted {
		color = tester.COLOR_FAILURE
	}

	tester.AnnotatePointColor("RPC",
		fmt.Sprintf("%s(%d<->%d)", "🗳️", rf.me, peerId),
		fmt.Sprintf("RequestVote<br><br>Arguments:<br>%+v<br><br>Reply:<br>%+v", args, reply), color)
	return true
}

// RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// Rule 2 for all servers
	// If RPC request or response contains term > currentTerm, set currentTerm
	// = term, convert to follower (S5.1)
	rf.maybeUpdateTerm(args.Term)

	reply.Term = rf.p.currentTerm

	// Receiver implementation note 1
	// Reply false if term < currentTerm (S5.1)
	if args.Term < rf.p.currentTerm {
		reply.VoteGranted = false
		return
	}

	// Receiver implementation note 2
	// If votedFor is null or candidateId, and candidate's log is at least as
	// up-to-date as receiver's log, grant vote (S5.2, S5.4)
	lastLogEntry := rf.lastLogEntry()
	upToDate := args.LastLogTerm > lastLogEntry.Term ||
		(args.LastLogTerm == lastLogEntry.Term && args.LastLogIndex >= lastLogEntry.Index)
	if (rf.p.votedFor == -1 || rf.p.votedFor == args.CandidateId) && upToDate {
		rf.p.votedFor = args.CandidateId
		rf.persist()
		reply.VoteGranted = true
		rf.resetElectionTimeout()
		rf.logln("Voted:", args.CandidateId)
		return
	}
	reply.VoteGranted = false
}

// Send RequestVote RPC to a peer.
//
// The number of votes is a shared counter that should be atomically modified
// because the PRCs are sent in parallel. The majority is the number of votes
// needed to win an election.
func (rf *Raft) sendRequestVote(peerId int, args *RequestVoteArgs, numVotes *uint32) {
	reply := RequestVoteReply{}
	if !rf.callRequestVote(peerId, args, &reply) {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// Rule 2 for all servers
	// If RPC request or response contains term > currentTerm, set currentTerm
	// = term, convert to follower (S5.1)
	rf.maybeUpdateTerm(reply.Term)

	// Rule 2 for candidates (S5.2)
	// If votes received from majority of servers: become leader
	if reply.VoteGranted {
		atomic.AddUint32(numVotes, 1)
		majority := (len(rf.peers) + 1) / 2
		if rf.role == Candidate && int(atomic.LoadUint32(numVotes)) >= majority {
			rf.switchToLeader()
		}
	}
}

// Start an election if the election timeout has elapsed.
//
// This will request votes from all peers. The RPCs are sent each in a separate
// goroutine to avoid blocking. This method is called by followers and
// candidates and must have lock held.
func (rf *Raft) maybeStartElection() {
	// Rule 2 for followers (S5.2)
	// If election timeout elapses without receiving AppendEntries RPC from
	// current leader or granting vote to candidate: convert to candidate
	// Rule 4 for candidates (S5.2)
	// If election timeout elapses: start new election
	if time.Now().Before(rf.electionTimeout) {
		return
	}
	rf.role = Candidate
	rf.logln("Become candidate")

	// Rule 1 for candidates (S5.2) Step 1-3
	// - Increment currentTerm
	// - Vote for self
	// - Reset election timeout
	rf.p.currentTerm++
	rf.p.votedFor = rf.me
	rf.persist()
	rf.resetElectionTimeout()

	// Rule 1 for candidates (S5.2) Step 4
	// - Send RequestVote RPCs to all other servers
	lastLogEntry := rf.lastLogEntry()
	args := RequestVoteArgs{
		Term:         rf.p.currentTerm,
		CandidateId:  rf.me,
		LastLogIndex: lastLogEntry.Index,
		LastLogTerm:  lastLogEntry.Term,
	}
	numVotes := uint32(1)
	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		go rf.sendRequestVote(i, &args, &numVotes)
	}
}

// Switch to leader role.
//
// This method is called by candidates and must have lock held.
func (rf *Raft) switchToLeader() {
	rf.role = Leader
	reinitLeaderStates(rf)
	rf.logln("Become leader")

	// Rule 1 for leaders
	// Upon election: send initial empty AppendEntries RPCs (heartbeats)
	// to each server; repeat during idle periods to prevent election
	// timeouts (S5.2)
	rf.heartbeat()
}
