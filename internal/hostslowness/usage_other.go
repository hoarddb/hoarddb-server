//go:build !linux

package hostslowness

// Read is the zero Usage where the kernel keeps no per-thread run-queue account this
// package can read. The harness runs on Linux (the test VMs and the gate host); elsewhere
// Stretch is 1 and a bound stays the figure it has always been.
func Read() Usage { return Usage{} }
