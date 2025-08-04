package raft

import (
	"fmt"
	"log"
	"os"
	"strings"

	tester "6.5840/tester"
)

var roleRepr map[RaftRole]string = map[RaftRole]string{
	Follower:  "F",
	Candidate: "C",
	Leader:    "L",
}

const logDetailsFormat = "%s%d<br><br>" +
	"t: %d<br>" +
	"vote: %d<br>" +
	"committed: %d<br>" +
	"applied: %d<br>" +
	"next[]: %v<br>" +
	"match[]: %v<br>" +
	"snapshot: (,%d/%d]<br>" +
	"off: %d<br><br>%s"

// Log writer to stderr with necessary server information prepended.
type LogWriter struct {
	rf *Raft
}

func (lw *LogWriter) Write(p []byte) (n int, err error) {
	return fmt.Fprintf(os.Stderr, "\033[2m[%s%d|t%d|%d,%d] %s\033[0m",
		roleRepr[lw.rf.role], lw.rf.me, lw.rf.p.currentTerm, lw.rf.commitIndex,
		lw.rf.lastApplied, p)
}

// Initialize logging.
//
// Unless RAFT_LOG=1, this disables all logging output. Unless RAFT_VIZ=1, this
// disables visualization output.
func (rf *Raft) initLogger() {
	rf.viz = os.Getenv("RAFT_VIZ") == "1"
	rf.logger = nil
	if os.Getenv("RAFT_LOG") == "1" {
		writer := LogWriter{rf}
		rf.logger = log.New(&writer, "", log.Ltime)
	}
}

// Get a string representation of this server's details.
func (rf *Raft) getDetails() string {
	logReprs := make([]string, len(rf.p.logEntries))
	for i, entry := range rf.p.logEntries {
		logReprs[i] = entry.String()
	}
	return fmt.Sprintf(logDetailsFormat,
		roleRepr[rf.role], rf.me, rf.p.currentTerm, rf.p.votedFor,
		rf.commitIndex, rf.lastApplied, rf.nextIndex, rf.matchIndex,
		rf.p.snapshotLastIncludedIndex, rf.p.snapshotLastIncludedTerm,
		rf.p.logOffset, strings.Join(logReprs, "<br>"))
}

// Wrapper of log.Printf.
//
// This method must be called with lock held.
func (rf *Raft) logf(format string, args ...interface{}) {
	if rf.logger != nil {
		rf.logger.Printf(format, args...)
	}
	if rf.viz {
		tester.Annotate(fmt.Sprintln("Server", rf.me), fmt.Sprintf(format, args...), rf.getDetails())
	}
}

// Wrapper of log.Println.
//
// This method must be called with lock held.
func (rf *Raft) logln(args ...interface{}) {
	if rf.logger != nil {
		rf.logger.Println(args...)
	}
	if rf.viz {
		tester.Annotate(fmt.Sprintln("Server", rf.me), fmt.Sprintln(args...), rf.getDetails())
	}
}
