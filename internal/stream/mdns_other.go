//go:build !linux && !darwin

package stream

import "fmt"

func (m *Manager) MonitorMDns() error {
	return fmt.Errorf("mDNS discovery is not supported on this platform")
}
