// InstallSnapshot RPC definition, handler, and related methods.

package raft

import (
	"fmt"

	"6.5840/raftapi"
	tester "6.5840/tester"
)

// InstallSnapshot RPC arguments.
type InstallSnapshotArgs struct {
	Term              int    // Leader's term
	LeaderId          int    // Leader ID so follower can redirect clients
	LastIncludedIndex int    // The index that the snapshot replaces up through (inclusive)
	LastIncludedTerm  int    // Term of entry at LastIncludedIndex
	Data              []byte // Raw bytes of the snapshot
}

func (args InstallSnapshotArgs) String() string {
	return fmt.Sprintf("{Term:%d LeaderId:%d LastIncludedIndex:%d LastIncludedTerm:%d Data:%dB}",
		args.Term, args.LeaderId, args.LastIncludedIndex, args.LastIncludedTerm, len(args.Data))
}

// InstallSnapshot RPC reply.
type InstallSnapshotReply struct {
	Term int // Current term for leader to update itself
}

// Wrapper around Call("Raft.InstallSnapshot").
func (rf *Raft) callInstallSnapshot(peerId int, args *InstallSnapshotArgs, reply *InstallSnapshotReply) bool {
	if !rf.viz {
		return rf.peers[peerId].Call("Raft.InstallSnapshot", args, reply)
	}

	success := rf.peers[peerId].Call("Raft.InstallSnapshot", args, reply)
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if !success {
		tester.AnnotatePointColor("RPC",
			fmt.Sprintf("%s(%d X %d)", "🖼️", rf.me, peerId),
			"Unreachable", tester.COLOR_FAILURE)
		return false
	}

	tester.AnnotatePointColor("RPC",
		fmt.Sprintf("%s(%d<->%d)", "🖼️", rf.me, peerId),
		fmt.Sprintf("InstallSnapshot<br><br>Arguments:<br>%+v<br><br>Reply:<br>%+v", args, reply), tester.COLOR_SUCCESS)
	return true
}

// InstallSnapshot RPC handler.
//
// See receiver implementation notes in S7 and Figure 13.
func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()

	// Rule 2 for all servers
	// If RPC request or response contains term > currentTerm, set currentTerm
	// = term, convert to follower (S5.1)
	rf.maybeUpdateTerm(args.Term)

	reply.Term = rf.p.currentTerm

	if args.Term < rf.p.currentTerm ||
		args.LastIncludedIndex <= rf.p.snapshotLastIncludedIndex {
		rf.mu.Unlock()
		return
	}

	rf.resetElectionTimeout()

	rf.p.snapshot = args.Data
	rf.p.snapshotLastIncludedIndex = args.LastIncludedIndex
	rf.p.snapshotLastIncludedTerm = args.LastIncludedTerm
	// Discard all log entries except for the dummy entry, but properly set its
	// index and term so things can work when we look at previous log entry
	rf.p.logEntries = rf.p.logEntries[:1]
	rf.p.logEntries[0].Index = args.LastIncludedIndex
	rf.p.logEntries[0].Term = args.LastIncludedTerm
	rf.p.logOffset = args.LastIncludedIndex
	rf.persist()

	rf.commitIndex = rf.p.logOffset
	rf.lastApplied = rf.p.logOffset

	message := raftapi.ApplyMsg{
		SnapshotValid: true,
		Snapshot:      rf.p.snapshot,
		SnapshotTerm:  rf.p.snapshotLastIncludedTerm,
		SnapshotIndex: rf.p.snapshotLastIncludedIndex,
	}
	rf.mu.Unlock()

	if !rf.killed() {
		rf.applyCh <- message
	}
}

// Send InstallSnapshot RPC to a peer.
func (rf *Raft) sendInstallSnapshot(peerId int) {
	rf.mu.Lock()
	args := InstallSnapshotArgs{
		Term:              rf.p.currentTerm,
		LeaderId:          rf.me,
		LastIncludedIndex: rf.p.snapshotLastIncludedIndex,
		LastIncludedTerm:  rf.p.snapshotLastIncludedTerm,
		Data:              rf.p.snapshot,
	}
	rf.mu.Unlock()

	reply := InstallSnapshotReply{}
	if !rf.callInstallSnapshot(peerId, &args, &reply) {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// Rule 2 for all servers
	// If RPC request or response contains term > currentTerm, set
	// currentTerm = term, convert to follower (S5.1)
	rf.maybeUpdateTerm(reply.Term)
}
