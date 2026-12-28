//go:build !faultinject

// Package fault marks places where crash experiments may kill the process. It
// does nothing unless built with -tags faultinject.
package fault

func Point(string) {}
