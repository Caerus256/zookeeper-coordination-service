// Package server is one coordination server: client connections, reads, write
// forwarding, the apply loop, sessions and the serving rule (Tasks 9-11). It also
// holds the peer RPC transport (Task 8) and DevLog, a single-node stand-in for
// Raft used before Raft is ready.
package server
