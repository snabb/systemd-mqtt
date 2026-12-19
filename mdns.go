package main

import (
	"context"
	"errors"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/godbus/dbus/v5"
)

const (
	avahiName        = "org.freedesktop.Avahi"
	avahiServer      = "org.freedesktop.Avahi.Server"
	avahiUnspecified = int32(-1)
	avahiIPv4        = int32(0)
	avahiIPv6        = int32(1)

	// Avahi gives up on unknown names after 5 s. Half of mqttConnectTimeout is
	// left for the fallback and the connection itself.
	mdnsTimeout = 5 * time.Second
)

func isMDNSName(host string) bool {
	return strings.HasSuffix(strings.ToLower(strings.TrimSuffix(host, ".")), ".local")
}

// resolveMDNS looks a name up with Avahi. Go's own resolver does not use NSS,
// through which other programs reach Avahi.
func (b *systemBus) resolveMDNS(ctx context.Context, host string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, mdnsTimeout)
	defer cancel()

	type result struct {
		address string
		err     error
	}
	lookup := func(protocol int32) <-chan result {
		ch := make(chan result, 1)
		go func() {
			var r result
			r.address, r.err = b.avahiLookup(ctx, host, protocol)
			ch <- r
		}()
		return ch
	}
	// Prefer IPv4, as a name's IPv6 address may only be link-local.
	v4, v6 := lookup(avahiIPv4), lookup(avahiIPv6)
	first := <-v4
	if first.err == nil {
		return first.address, nil
	}
	second := <-v6
	if second.err == nil {
		return second.address, nil
	}
	return "", errors.Join(first.err, second.err)
}

func (b *systemBus) avahiLookup(ctx context.Context, host string, protocol int32) (string, error) {
	var index, replyProtocol, addressProtocol int32
	var name, address string
	var flags uint32
	// Do not start Avahi on machines that chose not to run it.
	err := b.conn.Object(avahiName, "/").CallWithContext(ctx, avahiServer+".ResolveHostName", dbus.FlagNoAutoStart,
		avahiUnspecified, avahiUnspecified, host, protocol, uint32(0)).
		Store(&index, &replyProtocol, &name, &addressProtocol, &address, &flags)
	if err != nil {
		return "", err
	}
	ip := net.ParseIP(address)
	if ip == nil {
		return "", errors.New("invalid address from Avahi: " + address)
	}
	if ip.IsLinkLocalUnicast() && ip.To4() == nil {
		// Looking up the interface's name would need a netlink socket, which
		// the unit file does not allow.
		address += "%" + strconv.Itoa(int(index))
	}
	return address, nil
}
