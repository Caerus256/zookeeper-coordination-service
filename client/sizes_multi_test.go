//go:build multiserver

package client_test

// clusterSizes: one server on DevLog, then three on real Raft.
var clusterSizes = []int{1, 3}
