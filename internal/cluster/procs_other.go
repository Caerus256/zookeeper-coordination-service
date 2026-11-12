//go:build !unix

package cluster

import (
	"os"
	"os/exec"
)

// Outside Unix there are no sessions or signals to speak of, so this is
// best effort: Kill and Stop both end the process outright.
func detach(cmd *exec.Cmd) {}

func alive(pid int) bool {
	p, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	return p.Signal(os.Signal(nil)) == nil
}

func signalKill(pid int) error {
	p, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	return p.Kill()
}

func signalTerm(pid int) error { return signalKill(pid) }
