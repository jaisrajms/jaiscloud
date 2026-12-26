package clock

// TEST-ONLY SEAM — not part of the production API.
//
// UninstallVirtualClockForTesting clears the virtual-time guard, detaches any
// writer capability, and restores the real clock. It is kept exported solely
// because existing cross-package test cleanups in internal/config and
// internal/admin call it directly. Production code must never call it: virtual
// mode never transitions back to real/fixed/offset, and no production API
// (Owner, VirtualClock, or VirtualClockWriter) exposes an uninstall operation.
func UninstallVirtualClockForTesting() {
	clockMu.Lock()
	defer clockMu.Unlock()
	virtualClock = nil
	virtualClockGen++
	globalClock.Store(clockHolder{RealClock{}})
}
