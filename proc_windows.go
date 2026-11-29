//go:build windows

package main

import (
	"os/exec"
	"strconv"
)

func setProcGroup(*exec.Cmd) {}

// killTree kills the harness and everything it spawned.
// shortcut: taskkill walks the tree by parent PID, so orphans whose parent already exited survive; use a Job Object if that bites.
func killTree(c *exec.Cmd) error {
	if err := exec.Command("taskkill", "/T", "/F", "/PID", strconv.Itoa(c.Process.Pid)).Run(); err != nil {
		return c.Process.Kill()
	}
	return nil
}
