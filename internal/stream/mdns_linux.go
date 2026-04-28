//go:build linux

package stream

import (
	"fmt"
	"net"
	"net/url"
	"time"

	"github.com/godbus/dbus/v5"
	"github.com/holoplot/go-avahi"
)

const mDnsResolveTimeout = time.Minute

func (m *Manager) MonitorMDns() error {
	var err error

	dbusConn, err := dbus.SystemBus()
	if err != nil {
		return fmt.Errorf("can not connect to dbus: %w", err)
	}

	avahiServer, err := avahi.ServerNew(dbusConn)
	if err != nil {
		return fmt.Errorf("avahi.ServerNew() failed: %w", err)
	}

	keyForService := func(service avahi.Service) string {
		return fmt.Sprintf("%s.%s@%d_%d", service.Name, service.Domain, service.Interface, service.Protocol)
	}

	go func() {
		serviceBrowser, err := avahiServer.ServiceBrowserNew(avahi.InterfaceUnspec, avahi.ProtoUnspec,
			mDnsRavennaServiceName, "local", 0)
		if err != nil {
			fmt.Printf("avahi.ServiceBrowserNew() failed: %v\n", err)
			return
		}

		for {
			select {
			case avahiService, ok := <-serviceBrowser.AddChannel:
				if !ok {
					return
				}

				go func(service avahi.Service) {
					resolver, err := avahiServer.ServiceResolverNew(
						service.Interface, service.Protocol, service.Name,
						service.Type, service.Domain, service.Protocol, 0)
					if err != nil {
						fmt.Printf("avahi.ServiceResolverNew() failed: %v\n", err)
						return
					}

					for {
						select {
						case r := <-resolver.FoundChannel:
							uri := fmt.Sprintf("rtsp://%s:%d/by-name/%s",
								r.Address, r.Port, url.PathEscape(service.Name))

							sdpBytes, err := readRTSP(uri)
							if err != nil {
								return
							}

							ifiName := "unknown"

							if ifi, err := net.InterfaceByIndex(int(service.Interface)); err == nil {
								ifiName = ifi.Name
							}

							stream, err := m.AddStreamFromSDP(sdpBytes, DiscoveryMethodMDNS, ifiName)
							if err != nil {
								return
							}

							m.mutex.Lock()
							m.mDnsServiceStreams[keyForService(service)] = mDnsServiceRef{
								streamID: stream.ID,
								source:   ifiName,
							}
							m.mutex.Unlock()

							return

						case <-time.After(mDnsResolveTimeout):
							return
						}
					}
				}(avahiService)

			case avahiService, ok := <-serviceBrowser.RemoveChannel:
				if !ok {
					return
				}

				key := keyForService(avahiService)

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
		}
	}()

	return nil
}
