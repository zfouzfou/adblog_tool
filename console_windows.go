//go:build windows

package main

import (
	"syscall"
	"time"
)

var (
	kernel32DLL         = syscall.NewLazyDLL("kernel32.dll")
	procSetConsoleCtrl  = kernel32DLL.NewProc("SetConsoleCtrlHandler")
	consoleCtrlCallback uintptr // must stay referenced for the lifetime of the process
)

const (
	ctrlCloseEvent    = 2
	ctrlLogoffEvent   = 5
	ctrlShutdownEvent = 6
)

// installCloseHandler turns "close console window" / logoff / shutdown into the
// same graceful shutdown as Ctrl+C. Windows terminates the process a few
// seconds after CTRL_CLOSE_EVENT once this handler returns, so the handler
// blocks (up to 4s) until main reports it has flushed logs and stopped the
// device side commands.
func installCloseHandler(cancel func(), done <-chan struct{}) {
	cb := syscall.NewCallback(func(ctrl uint32) uintptr {
		switch ctrl {
		case ctrlCloseEvent, ctrlLogoffEvent, ctrlShutdownEvent:
			go cancel()
			select {
			case <-done:
			case <-time.After(4 * time.Second):
			}
			return 1 // handled
		}
		return 0 // let the default handler deal with Ctrl+C / Ctrl+Break
	})
	consoleCtrlCallback = cb
	_, _, _ = procSetConsoleCtrl.Call(cb, 1)
}
