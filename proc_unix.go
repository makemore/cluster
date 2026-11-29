//go:build !windows

package main

import (
	"os/exec"
	"syscall"
)

func setProcGroup(c *exec.Cmd) { c.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} }

// killTree kills the harness and everything it spawned (agents start shells, servers, test runners).
func killTree(c *exec.Cmd) error { return syscall.Kill(-c.Process.Pid, syscall.SIGKILL) }
