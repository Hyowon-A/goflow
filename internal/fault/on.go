//go:build faultinject

// Package fault kills the process at the point named by GOFLOW_FAULT.
package fault

import (
	"log"
	"os"
	"syscall"
)

var target = os.Getenv("GOFLOW_FAULT")

func Point(name string) {
	if name != target {
		return
	}
	log.Printf("fault injected at %s", name)
	_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	select {} // Never run past the point while the signal is delivered.
}
