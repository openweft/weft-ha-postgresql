package main

import (
	"bytes"
	"strings"
	"testing"
)

// The agent refuses, before it starts anything, an etcd session TTL that is not
// above twice the reconcile interval.
func TestAgentRefusesTTLNotAboveTwoIntervals(t *testing.T) {
	root := rootCmd()
	var out bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&out)
	root.SetArgs([]string{
		"agent",
		"--node-name", "n1", "--cluster-name", "c", "--dc", "dc1",
		"--etcd", "127.0.0.1:1", "--postgres-uri", "postgres://x@127.0.0.1:1/db",
		"--etcd-session-ttl", "10", "--reconcile-interval", "5s",
	})
	err := root.Execute()
	if err == nil || !strings.Contains(err.Error(), "etcd-session-ttl") {
		t.Fatalf("err = %v, want a refusal naming etcd-session-ttl", err)
	}
}
