// AppendEntries RPC definition, handler, and related methods.

package raft

import (
	"fmt"

	tester "6.5840/tester"
)

// AppendEntries RPC arguments.
type AppendEntriesArgs struct {
	Term         int        // Leader's term
	LeaderId     int        // Leader ID so follower can redirect clients
	PrevLogIndex int        // Index of log entry immediately preceding new ones
	PrevLogTerm  int        // Term of prevLogIndex entry
	Entries      []LogEntry // Log entries to store, empty for heartbeat
	LeaderCommit int        // Leader's commitIndex
}

// AppendEntries RPC reply.
type AppendEntriesReply struct {
	Term    int  // Current term for leader to update itself
	Success bool // Whether follower contained entry matching prevLogIndex and prevLogTerm

	// Receiver implementation note 2
	// Reply false if log doesn't contain an entry at prevLogIndex whose term
	// matches prevLogTerm (S5.3)
	// NOTE: The following fields are set only if replying false because of the
	// above condition; the condition can be split into two cases:
	// 1. Log does not contain an entry at prevLogIndex (no desired entry)
	// 2. Log contains an entry at prevLogIndex but its term does not match
	//    prevLogTerm (conflicting entry)

	X      bool // False if no desired entry, true if conflicting entry
	XTerm  int  // -1 if no desired entry, otherwise term of the conflicting entry
	XIndex int  // -1 if no desired entry, otherwise index of the first entry with XTerm
	XLen   int  // Log length
}

// Wrapper around Call("Raft.AppendEntries").
func (rf *Raft) callAppendEntries(peerId int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	if !rf.viz {
		return rf.peers[peerId].Call("Raft.AppendEntries", args, reply)
	}

	success := rf.peers[peerId].Call("Raft.AppendEntries", args, reply)
	rf.mu.Lock()
	defer rf.mu.Unlock()

	repr := "📧"
	if len(args.Entries) == 0 {
		repr = "❤️"
	}

	if !success {
		tester.AnnotatePointColor("RPC",
			fmt.Sprintf("%s(%d X %d)", repr, rf.me, peerId),
			"Unreachable", tester.COLOR_FAILURE)
		return false
	}

	color := tester.COLOR_SUCCESS
	if !reply.Success {
		color = tester.COLOR_FAILURE
	}

	tester.AnnotatePointColor("RPC",
		fmt.Sprintf("%s(%d<->%d)", repr, rf.me, peerId),
		fmt.Sprintf("AppendEntries<br><br>Arguments:<br>%+v<br><br>Reply:<br>%+v", args, reply), color)
	return true
}

// AppendEntries RPC handler.
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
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
		reply.Success = false
		return
	}

	rf.resetElectionTimeout()

	// Rule 3 for candidates
	// If AppendEntries RPC received from new leader, convert to follower (S5.2)
	if rf.role == Candidate {
		rf.role = Follower
		rf.logln("Become follower")
	}

	// NOTE: We cannot early return here even if the RPC carries no log entries,
	// otherwise we will not be able to catch up with the leader with the
	// regular heartbeats. Due to this reason, we require that all AppendEntries
	// RPCs carry all necessary information with them, otherwise we can end up
	// making wrong decisions. For instance, if heartbeats intentionally carry
	// no log entries, we will not be able to sync our log entries correctly,
	// but still end up updating commitIndex and commit a wrong log entry.

	// Receiver implementation note 2
	// Reply false if log doesn't contain an entry at prevLogIndex whose term
	// matches prevLogTerm (S5.3)
	lastLogIndex := rf.lastLogEntry().Index
	if args.PrevLogIndex < rf.p.logOffset {
		if args.PrevLogTerm != rf.p.snapshotLastIncludedTerm ||
			args.PrevLogIndex != rf.p.snapshotLastIncludedIndex {
			reply.Success = false
			return
		}
	} else {
		if args.PrevLogIndex > lastLogIndex {
			reply.Success = false
			reply.X = true
			reply.XTerm = -1
			reply.XIndex = -1
			reply.XLen = lastLogIndex + 1
			rf.logf("No entry @ %d", args.PrevLogIndex)
			return
		}

		prevLogEntry := rf.logEntryAt(args.PrevLogIndex)
		if prevLogEntry.Term != args.PrevLogTerm {
			reply.Success = false
			reply.X = true
			reply.XTerm = prevLogEntry.Term
			reply.XIndex = 0
			for i := args.PrevLogIndex; i >= rf.p.logOffset; i-- {
				if rf.logEntryAt(i).Term != reply.XTerm {
					reply.XIndex = i + 1
					break
				}
			}
			reply.XLen = lastLogIndex + 1
			rf.logf("Conflict @ %d/%d", args.PrevLogIndex, args.PrevLogTerm)
			return
		}
	}

	// Receiver implementation note 3
	// If an existing entry conflicts with a new one (same index but different
	// terms), delete the existing entry and all that follow it (S5.3)
	for _, entry := range args.Entries {
		if entry.Index <= lastLogIndex &&
			rf.logEntryAt(entry.Index).Term != entry.Term {
			rf.p.logEntries = rf.logEntriesBefore(entry.Index)
			rf.logf("Truncate [:%d]", entry.Index)
			lastLogIndex = rf.lastLogEntry().Index
			break
		}
	}

	// Receiver implementation note 4
	// Append any new entries not already in the log
	for i, entry := range args.Entries {
		if entry.Index > lastLogIndex {
			rf.p.logEntries = append(rf.p.logEntries, args.Entries[i:]...)
			break
		}
	}

	// Receiver implementation note 5
	// If leaderCommit > commitIndex, set commitIndex to the minimum between
	// leaderCommit and index of last new entry
	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = min(args.LeaderCommit, lastLogIndex)
		rf.applyCond.Signal()
	}

	rf.persist()
	reply.Success = true
}

// Send AppendEntries RPC to a peer.
func (rf *Raft) sendAppendEntries(peerId int, args *AppendEntriesArgs) {
	reply := AppendEntriesReply{}
	if !rf.callAppendEntries(peerId, args, &reply) {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// Rule 2 for all servers
	// If RPC request or response contains term > currentTerm, set
	// currentTerm = term, convert to follower (S5.1)
	rf.maybeUpdateTerm(reply.Term)
	if rf.role != Leader {
		return
	}

	if reply.Success {
		rf.onAppendEntriesSuccess(peerId, args)
	} else {
		rf.onAppendEntriesRejected(peerId, &reply)
	}
}

// On receiving success reply from AppendEntries RPC.
//
// This method is called by the leader after receiving AppendEntries reply and
// must have lock held.
func (rf *Raft) onAppendEntriesSuccess(peerId int, args *AppendEntriesArgs) {
	// Rule 3 for leaders Case 1
	// - If successful: update nextIndex and matchIndex for follower (S5.3)
	matchIndex := args.PrevLogIndex + len(args.Entries)
	rf.nextIndex[peerId] = max(rf.nextIndex[peerId], matchIndex+1)
	rf.matchIndex[peerId] = matchIndex

	// Rule 4 for leaders
	// If there exists an N such that N > commitIndex, a majority of
	// matchIndex[i] >= N, and log[N].term == currentTerm: set commitIndex = N
	// (S5.3, S5.4)
	// NOTE: We iterate from the highest index backwards, so that once
	// we find such a commitIndex, we can break directly
	majority := (len(rf.peers) + 1) / 2
	for n := rf.lastLogEntry().Index; n > rf.commitIndex; n-- {
		if rf.logEntryAt(n).Term != rf.p.currentTerm {
			continue
		}
		count := 1
		for i := range rf.peers {
			if i != rf.me && rf.matchIndex[i] >= n {
				count++
			}
		}
		if count >= majority {
			rf.commitIndex = n
			rf.applyCond.Signal()
			break
		}
	}
}

// On receiving rejected reply from AppendEntries RPC.
//
// This method is called by the leader after receiving AppendEntries reply and
// must have lock held.
func (rf *Raft) onAppendEntriesRejected(peerId int, reply *AppendEntriesReply) {
	// Rule 3 for leaders Case 2
	// - If AppendEntries fails because of log inconsistency: decrement
	//   nextIndex and retry
	// NOTE: We do not explicitly retry; the next heartbeat will notice that
	// nextIndex has been decremented and will carry appropriate log entries
	// in its AppendEntries RPC
	if !reply.X {
		rf.nextIndex[peerId]--
		return
	}

	// NOTE: The following is based on this extra note from the Raft paper
	// (S5.3, third to the last paragraph, marked by a gray line):
	// If desired, the protocol can be optimized to reduce the number of
	// rejected AppendEntries RPCs. For example, when rejecting an AppendEntries
	// request, the follower can include the term of the conflicting entry and
	// the first index it stores for that term. With this information, the
	// leader can decrement nextIndex to bypass all of the conflicting entries
	// in that term; one AppendEntries RPC will be required for each term with
	// conflicting entries, rather than one RPC per entry.

	// The follower's log does not contain an entry at prevLogIndex, i.e., too
	// short; then we can directly decrement nextIndex to the follower's log
	// length because we are sure all nextIndex greater than that will be
	// rejected for the same reason
	if reply.XTerm == -1 {
		if reply.XLen <= rf.p.snapshotLastIncludedIndex {
			go rf.sendInstallSnapshot(peerId)
		}
		rf.nextIndex[peerId] = reply.XLen
		return
	}

	// The follower's log does contain an entry at prevLogIndex, but with a
	// conflicting XTerm, so we can safely bypass all entries in XTerm; consider
	// the following examples:
	//
	// Leader:   1 1 1 2 2 3 3 4 4 4 5 5 5
	// Follower: 1 1 1 2 2 3 3 3 3 3 3 3 3
	//                             ^ rejected prevLogIndex and prevLogTerm
	//                     ^ XTerm and XIndex
	//
	// In this case, we can decrement nextIndex directly to our first entry in
	// term 4, i.e., the first entry that is after XTerm. This is safe because
	// all entries in between this (inclusive) and the rejected prevLogIndex
	// will not have XTerm, and hence will be rejected.
	//
	// Leader:   1 1 1 2 2 2 2 4 4 4 5 5 5
	// Follower: 1 1 1 2 2 3 3 3 3 3 3 3 3
	//                             ^ rejected prevLogIndex and prevLogTerm
	//                     ^ XTerm and XIndex
	//
	// In this case, we can decrement nextIndex to XIndex+1. This is safe
	// because different from the previous example, we do not have any entry in
	// XTerm, and all entries where the follower has XTerm will be rejected.
	//
	// Therefore, our first step would be to determine if we have any entry in
	// XTerm, and if so, find our last entry in XTerm (because we need to look
	// for the first entry after XTerm).
	lastLogIndexInXTerm := -1
	for i := rf.lastLogEntry().Index; i >= rf.p.logOffset; i-- {
		term := rf.logEntryAt(i).Term
		if term == reply.XTerm {
			lastLogIndexInXTerm = i
			break
		} else if term < reply.XTerm {
			break
		}
	}
	if lastLogIndexInXTerm == -1 {
		if reply.XIndex == 0 {
			go rf.sendInstallSnapshot(peerId)
		}
		rf.nextIndex[peerId] = reply.XIndex
	} else {
		rf.nextIndex[peerId] = lastLogIndexInXTerm + 1
	}
}

// Try to replicate log entries to all peers.
//
// This method is called by the leader and must have lock held. If mandatory,
// AppendEntries RPCs will always be send, otherwise only when necessary. With
// no exception, all AppendEntries RPCs sent by this method will carry all
// necessary information with them.^1 This method is called by the leader and
// must have lock held.
//
// [1] One appealing approach would be to send no log entries for the regular
// heartbeats. This is not feasible because from the receiver's perspective, it
// cannot distinguish whether no log entries were sent because it is a heartbeat
// or because the leader has no new log entries to send. See more details in the
// receiver implementation (the AppendEntries handler method).
func (rf *Raft) replicateLogEntries(mandatory bool) {
	lastLogEntry := rf.lastLogEntry()

	// Rule 3 for leaders
	// If last log index >= nextIndex for a follower: send AppendEntries RPC
	// with log entries starting at nextIndex (S5.3)
	for i := range rf.peers {
		nextIndex := rf.nextIndex[i]
		if i == rf.me || (lastLogEntry.Index < nextIndex && !mandatory) {
			continue
		}

		args := AppendEntriesArgs{
			Term:         rf.p.currentTerm,
			LeaderId:     rf.me,
			LeaderCommit: rf.commitIndex,
		}
		if nextIndex-1 > rf.p.logOffset {
			prevLogEntry := rf.logEntryAt(nextIndex - 1)
			args.PrevLogIndex = prevLogEntry.Index
			args.PrevLogTerm = prevLogEntry.Term
		} else {
			args.PrevLogIndex = rf.p.snapshotLastIncludedIndex
			args.PrevLogTerm = rf.p.snapshotLastIncludedTerm
		}

		// Include log entries starting at nextIndex, if any; note that even if
		// isHeartbeat is true, it may end up being not an actual heartbeat but
		// carrying log entries if the follower is behind
		if nextIndex-1 >= rf.p.logOffset && lastLogEntry.Index >= nextIndex {
			args.Entries = make([]LogEntry, lastLogEntry.Index-nextIndex+1)
			copy(args.Entries, rf.logEntriesAfter(nextIndex))
		}

		go rf.sendAppendEntries(i, &args)
	}
}

// Handle a command received from client.
//
// This returns the index that the command will appear at if it is ever
// committed. This method is called by the leader and must have lock held.
func (rf *Raft) handleClientCommand(command interface{}) int {
	rf.logf("<- %.20s", fmt.Sprintf("%v", command))

	// Rule 2 for leaders
	// If command received from client: append entry to local log, respond after
	// entry applied to state machine (S5.3)
	entry := LogEntry{
		Command: command,
		Term:    rf.p.currentTerm,
		Index:   rf.lastLogEntry().Index + 1,
	}
	rf.p.logEntries = append(rf.p.logEntries, entry)
	rf.persist()

	rf.replicateLogEntries(false)
	return entry.Index
}

// Send heartbeat to all peers.
//
// This method is called by the leader and must have lock held.
func (rf *Raft) heartbeat() {
	rf.replicateLogEntries(true)
}
