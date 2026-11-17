//go:build !windows

package main

import "syscall"

// lowerPriority makes the simulator yield the CPU to interactive work.
func lowerPriority() error {
	return syscall.Setpriority(syscall.PRIO_PROCESS, 0, 10)
}
