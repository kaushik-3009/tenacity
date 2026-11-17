//go:build windows

package main

import "golang.org/x/sys/windows"

// lowerPriority makes the simulator yield the CPU to interactive work.
func lowerPriority() error {
	return windows.SetPriorityClass(windows.CurrentProcess(), windows.BELOW_NORMAL_PRIORITY_CLASS)
}
