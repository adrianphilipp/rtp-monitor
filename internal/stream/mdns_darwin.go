//go:build darwin

package stream

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"

	"github.com/brutella/dnssd"
)

func (m *Manager) MonitorMDns() error {
	service := mDnsRavennaServiceName + ".local."

	keyForEntry := func(e dnssd.BrowseEntry) string {
		return fmt.Sprintf("%s.%s@%s", e.Name, e.Domain, e.IfaceName)
	}

	addFn := func(e dnssd.BrowseEntry) {
		host := e.Host
		if len(e.IPs) > 0 {
			host = e.IPs[0].String()
		}

		uri := fmt.Sprintf("rtsp://%s:%d/by-name/%s",
			host, e.Port, url.PathEscape(e.Name))

		sdpBytes, err := readRTSP(uri)
		if err != nil {
			return
		}

		ifiName := e.IfaceName
		if ifiName == "" {
			ifiName = "unknown"
		}

		stream, err := m.AddStreamFromSDP(sdpBytes, DiscoveryMethodMDNS, ifiName)
		if err != nil {
			return
		}

		m.mutex.Lock()
		m.mDnsServiceStreams[keyForEntry(e)] = mDnsServiceRef{
			streamID: stream.ID,
			source:   ifiName,
		}
		m.mutex.Unlock()
	}

	rmvFn := func(e dnssd.BrowseEntry) {
		key := keyForEntry(e)

		m.mutex.Lock()
		ref, ok := m.mDnsServiceStreams[key]
		if ok {
			delete(m.mDnsServiceStreams, key)
			if stream, exists := m.streams[ref.streamID]; exists {
				stream.RemoveDiscovery(DiscoveryMethodMDNS, ref.source)
				if len(stream.Discoveries) == 0 {
					delete(m.streams, stream.ID)
				}
			}
		}
		m.mutex.Unlock()

		if ok {
			m.update()
		}
	}

	go func() {
		if err := dnssd.LookupType(context.Background(), service, addFn, rmvFn); err != nil {
			slog.Error("dnssd.LookupType failed", "error", err)
		}
	}()

	return nil
}
