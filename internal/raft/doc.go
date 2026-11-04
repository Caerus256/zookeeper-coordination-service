// Package raft is our own Raft: leader election, log replication, commit and
// the on-disk WAL (Tasks 5-7). It does no networking itself; the in-memory test
// simulator lives in sim_test.go.
package raft
