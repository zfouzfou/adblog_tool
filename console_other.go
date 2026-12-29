//go:build !windows

package main

// installCloseHandler is a no-op on Unix: closing a terminal or WSL window
// sends SIGHUP, which main already handles through the normal signal path.
func installCloseHandler(cancel func(), done <-chan struct{}) {}
