//go:build unix

package cluster

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"syscall"
)

// detach puts the server in its own session, so Ctrl-C in the terminal that
// ran `zkcli cluster start` doesn't take the servers down with it.
func detach(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
}

// alive reports whether pid is a running process. A zombie (exited but not
// yet reaped) counts as gone.
func alive(pid int) bool {
	if err := syscall.Kill(pid, 0); err != nil && !errors.Is(err, syscall.EPERM) {
		return false
	}
	return !isZombie(pid)
}

func signalKill(pid int) error { return syscall.Kill(pid, syscall.SIGKILL) }
func signalTerm(pid int) error { return syscall.Kill(pid, syscall.SIGTERM) }

// isZombie checks /proc on Linux. Elsewhere there's no /proc and we assume
// the process isn't a zombie.
func isZombie(pid int) bool {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return false
	}
	// The state is the first field after the command name, which is in
	// parentheses and may itself contain spaces.
	s := string(raw)
	i := strings.LastIndexByte(s, ')')
	return i >= 0 && i+2 < len(s) && s[i+2] == 'Z'
}
