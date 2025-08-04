package shardcfg

import (
	"testing"

	"6.5840/tester"
)

func TestBasic(t *testing.T) {
	const (
		Gid1 = 1
		Gid2 = 2
	)
	cfg := MakeShardConfig()
	cfg.CheckConfig(t, []tester.Tgid{})

	cfg.JoinBalance(map[tester.Tgid][]string{Gid1: {"x", "y", "z"}})
	cfg.CheckConfig(t, []tester.Tgid{Gid1})

	cfg.JoinBalance(map[tester.Tgid][]string{Gid2: {"a", "b", "c"}})
	cfg.CheckConfig(t, []tester.Tgid{Gid1, Gid2})

	sa1 := cfg.Groups[Gid1]
	if len(sa1) != 3 || sa1[0] != "x" || sa1[1] != "y" || sa1[2] != "z" {
		t.Fatalf("wrong servers for gid %v: %v\n", Gid1, sa1)
	}
	sa2 := cfg.Groups[Gid2]
	if len(sa2) != 3 || sa2[0] != "a" || sa2[1] != "b" || sa2[2] != "c" {
		t.Fatalf("wrong servers for gid %v: %v\n", Gid2, sa2)
	}

	cfg.LeaveBalance([]tester.Tgid{Gid1})
	cfg.CheckConfig(t, []tester.Tgid{Gid2})

	cfg.LeaveBalance([]tester.Tgid{Gid2})
	cfg.CheckConfig(t, []tester.Tgid{})
}
