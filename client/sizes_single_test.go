//go:build !multiserver

package client_test

// clusterSizes is the set of ensemble sizes the client tests run against.
// Sizes above 1 need Raft log replication (Task 6); until it lands they
// are only tried with `go test -tags multiserver ./client/`. Once Task 6
// is merged, delete this file and the build tag in sizes_multi_test.go.
var clusterSizes = []int{1}
