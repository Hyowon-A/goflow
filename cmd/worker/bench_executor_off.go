//go:build !faultinject

package main

import "github.com/Hyowon-A/goflow/internal/worker"

func benchExecutors() map[string]worker.Executor { return nil }
