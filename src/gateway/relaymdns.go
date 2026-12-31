package gateway

import (
	"encoding/binary"
	"fmt"
	"log"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

// The relay stands in for each connected intercom on the LAN (docs/Relay.md,
// step 3): it opens a port P for the intercom and announces the intercom over mDNS
// as Kiosk Satellite announces itself, with the gateway's address and P. A
// kiosk then calls the intercom at gateway:P, and every connection there goes
// through the tunnel to the intercom's own server.

const (
	relayRecordTTL = 4500 // the service records, as Kiosk Satellite sets them
	relayHostTTL   = 120  // the A record
)

// IntercomAnnouncement is the mDNS response that announces an intercom at ip:port:
// PTR, SRV, TXT (id, name, version, port, tls) and A. ttl 0 is the goodbye.
func IntercomAnnouncement(id, name, version string, port int, tls bool, ip net.IP, ttl uint32) []byte {
	inst := "ks-" + id + "." + mdnsService
	host := "ks-relay-" + id + ".local"
	hostTTL := uint32(relayHostTTL)
	if ttl == 0 {
		hostTTL = 0
	}
	b := []byte{0, 0, 0x84, 0, 0, 0, 0, 4, 0, 0, 0, 0}
	b = dnsRecord(b, mdnsService, 12, 1, ttl, dnsName(nil, inst))
	srv := binary.BigEndian.AppendUint16([]byte{0, 0, 0, 0}, uint16(port))
	b = dnsRecord(b, inst, 33, 0x8001, ttl, dnsName(srv, host))
	entries := []string{"id=" + id, "name=" + name, "version=" + version, "port=" + strconv.Itoa(port)}
	if tls {
		entries = append(entries, "tls=1")
	}
	var txt []byte
	for _, e := range entries {
		if len(e) > 255 {
			e = e[:255]
		}
		txt = append(txt, byte(len(e)))
		txt = append(txt, e...)
	}
	b = dnsRecord(b, inst, 16, 0x8001, ttl, txt)
	return dnsRecord(b, host, 1, 0x8001, hostTTL, ip.To4())
}

// MonitorAnnouncement announces an intercom's baby monitor at ip:port as the
// plugin announces a kiosk's: PTR, SRV, TXT (name, version, tls, relay) and A.
// relay=1 tells listeners that the room comes through the tunnel, so they ask
// for G.722. ttl 0 is the goodbye.
func MonitorAnnouncement(id, name, version string, port int, tls bool, ip net.IP, ttl uint32) []byte {
	inst := "bm-" + id + "." + monitorService
	host := "ks-relay-" + id + ".local"
	hostTTL := uint32(relayHostTTL)
	if ttl == 0 {
		hostTTL = 0
	}
	b := []byte{0, 0, 0x84, 0, 0, 0, 0, 4, 0, 0, 0, 0}
	b = dnsRecord(b, monitorService, 12, 1, ttl, dnsName(nil, inst))
	srv := binary.BigEndian.AppendUint16([]byte{0, 0, 0, 0}, uint16(port))
	b = dnsRecord(b, inst, 33, 0x8001, ttl, dnsName(srv, host))
	flag := "0"
	if tls {
		flag = "1"
	}
	var txt []byte
	for _, e := range []string{"name=" + name, "version=" + version, "tls=" + flag, "relay=1"} {
		if len(e) > 255 {
			e = e[:255]
		}
		txt = append(txt, byte(len(e)))
		txt = append(txt, e...)
	}
	b = dnsRecord(b, inst, 16, 0x8001, ttl, txt)
	return dnsRecord(b, host, 1, 0x8001, hostTTL, ip.To4())
}

// GatewayAnnouncement announces the gateway itself, so the app finds the
// app's slug on the home network and can reach the relay through Home
// Assistant from outside: PTR, SRV (the page's port), TXT (id, slug, version)
// and A.
func GatewayAnnouncement(id, slug, version string, port int, ip net.IP, ttl uint32) []byte {
	inst := "intercom-gw-" + id + "." + gatewayService
	host := "intercom-gw-" + id + ".local"
	b := []byte{0, 0, 0x84, 0, 0, 0, 0, 4, 0, 0, 0, 0}
	b = dnsRecord(b, gatewayService, 12, 1, ttl, dnsName(nil, inst))
	srv := binary.BigEndian.AppendUint16([]byte{0, 0, 0, 0}, uint16(port))
	b = dnsRecord(b, inst, 33, 0x8001, ttl, dnsName(srv, host))
	var txt []byte
	for _, e := range []string{"id=" + id, "slug=" + slug, "version=" + version} {
		txt = append(txt, byte(len(e)))
		txt = append(txt, e...)
	}
	b = dnsRecord(b, inst, 16, 0x8001, ttl, txt)
	return dnsRecord(b, host, 1, 0x8001, ttl, ip.To4())
}

// SetSlug is the HA app's slug in Home Assistant; with it the gateway
// announces itself.
func (r *Relay) SetSlug(slug string) {
	r.mu.Lock()
	r.slug = slug
	r.mu.Unlock()
}

// SetUIPort is the port the page listens on, which the gateway's announcement
// names.
func (r *Relay) SetUIPort(port int) {
	r.mu.Lock()
	r.uiPort = port
	r.mu.Unlock()
}

func (r *Relay) uiPortNow() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.uiPort
}

// Slug is the HA app's slug.
func (r *Relay) Slug() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.slug
}

func (r *Relay) announceGateway() {
	r.say.Lock()
	defer r.say.Unlock()
	if r.silent {
		return
	}
	d := r.disc()
	if d == nil {
		return
	}
	if ip := r.lanIP(); ip != nil {
		d.Send(GatewayAnnouncement(r.store.Get().GatewayID, r.Slug(), Version, r.uiPortNow(), ip, relayHostTTL))
	}
}

func dnsName(b []byte, name string) []byte {
	for _, l := range strings.Split(name, ".") {
		b = append(b, byte(len(l)))
		b = append(b, l...)
	}
	return append(b, 0)
}

func dnsRecord(b []byte, name string, typ, class uint16, ttl uint32, rdata []byte) []byte {
	b = dnsName(b, name)
	b = binary.BigEndian.AppendUint16(b, typ)
	b = binary.BigEndian.AppendUint16(b, class)
	b = binary.BigEndian.AppendUint32(b, ttl)
	b = binary.BigEndian.AppendUint16(b, uint16(len(rdata)))
	return append(b, rdata...)
}

// lanIP is the address the kiosks reach the gateway at: the SIP setting
// when given, else the one multicast leaves from.
func (r *Relay) lanIP() net.IP {
	if ip := net.ParseIP(r.store.Get().SIP.LocalIP).To4(); ip != nil {
		return ip
	}
	c, err := net.Dial("udp4", mdnsGroup.String())
	if err != nil {
		return nil
	}
	defer c.Close()
	return c.LocalAddr().(*net.UDPAddr).IP.To4()
}

// announce sends one intercom's records, or its goodbye with ttl 0. Records go
// out only while the tunnel is the intercom's current one, so a loop that took
// the tunnel just before it ended cannot announce it after its goodbye. A
// goodbye is left out once the intercom has a new tunnel: it has the same name
// and would take the new one's records back.
func (r *Relay) announce(t *tunnel, ttl uint32) {
	r.say.Lock()
	defer r.say.Unlock()
	if ttl > 0 && r.silent {
		return
	}
	r.mu.Lock()
	cur := r.intercoms[t.id]
	r.mu.Unlock()
	if ttl > 0 && cur != t || ttl == 0 && cur != nil && cur != t {
		return
	}
	// An intercom back home announces itself under the same name: a goodbye would
	// take its own records back.
	if ttl == 0 && t.home.Load() {
		return
	}
	d := r.disc()
	port := t.portNow()
	if d == nil || port == 0 {
		return
	}
	ip := r.lanIP()
	if ip == nil {
		log.Printf("relay: no LAN address to announce intercom %q at", t.name)
		return
	}
	d.Send(IntercomAnnouncement(t.id, t.name, t.version, port, t.tls, ip, ttl))
	if mport, tls, version := t.monitorNow(); mport != 0 && ttl > 0 {
		d.Send(MonitorAnnouncement(t.id, t.name, version, mport, tls, ip, ttl))
	}
}

// announceMonitor sends an intercom's baby monitor records, or its goodbye
// with ttl 0, under the same rules as announce.
func (r *Relay) announceMonitor(t *tunnel, port int, tls bool, version string, ttl uint32) {
	r.say.Lock()
	defer r.say.Unlock()
	if ttl > 0 && r.silent || port == 0 {
		return
	}
	r.mu.Lock()
	cur := r.intercoms[t.id]
	r.mu.Unlock()
	// A newer tunnel of the intercom announces the same name: a goodbye would take its records.
	if ttl > 0 && cur != t || ttl == 0 && cur != nil && cur != t {
		return
	}
	d := r.disc()
	ip := r.lanIP()
	if d == nil || ip == nil {
		return
	}
	d.Send(MonitorAnnouncement(t.id, t.name, version, port, tls, ip, ttl))
}

// monitorNow is the intercom's baby monitor port, 0 while it sends none.
func (t *tunnel) monitorNow() (int, bool, string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.monPort, t.monTLS, t.monVersion
}

// monitorOf is the baby monitor port of the intercom with this id, 0 for none.
func (r *Relay) monitorOf(id string) int {
	r.mu.Lock()
	t := r.intercoms[id]
	r.mu.Unlock()
	if t == nil {
		return 0
	}
	port, _, _ := t.monitorNow()
	return port
}

// monitor opens port M while the intercom sends a room as a baby monitor, and
// announces it; off closes the port and says goodbye. The other intercoms'
// lists show the port at once.
func (t *tunnel) monitor(on, tls bool, version string) {
	r := t.relay
	t.mu.Lock()
	ln, port, wasTLS, wasVersion := t.monLn, t.monPort, t.monTLS, t.monVersion
	if on && ln != nil {
		t.monTLS, t.monVersion = tls, version
	}
	if !on {
		t.monLn, t.monPort = nil, 0
	}
	t.mu.Unlock()
	switch {
	case on && ln != nil:
		if tls != wasTLS || version != wasVersion {
			r.announceMonitor(t, port, tls, version, relayRecordTTL)
		}
		return
	case on:
		ln, port = r.listen(t.id + "/babymonitor")
		if ln == nil {
			log.Printf("relay: no free port for intercom %q's baby monitor", t.name)
			return
		}
		t.mu.Lock()
		if t.done {
			t.mu.Unlock()
			ln.Close()
			r.release(port)
			return
		}
		t.monLn, t.monPort, t.monTLS, t.monVersion = ln, port, tls, version
		t.mu.Unlock()
		log.Printf("relay: intercom %q sends a baby monitor, port %d", t.name, port)
		go t.accept(ln, "babymonitor")
		r.announceMonitor(t, port, tls, version, relayRecordTTL)
		go func() { // twice, a second apart, as for the intercom
			select {
			case <-time.After(time.Second):
				if p, s, v := t.monitorNow(); p == port {
					r.announceMonitor(t, p, s, v, relayRecordTTL)
				}
			case <-t.stop:
			}
		}()
	case ln != nil:
		ln.Close()
		r.release(port)
		r.announceMonitor(t, port, wasTLS, wasVersion, 0)
		log.Printf("relay: intercom %q stopped its baby monitor", t.name)
	default:
		return
	}
	r.kickOthers(t)
}

// Goodbye takes back the gateway's and the intercoms' records as the gateway
// stops, so the kiosks and the app do not keep them for their TTL; nothing
// is announced after it.
func (r *Relay) Goodbye() {
	r.say.Lock()
	defer r.say.Unlock()
	if r.silent {
		return
	}
	r.silent = true
	d := r.disc()
	ip := r.lanIP()
	if d == nil || ip == nil {
		return
	}
	d.Send(GatewayAnnouncement(r.store.Get().GatewayID, r.Slug(), Version, r.uiPortNow(), ip, 0))
	for _, k := range r.linesSaid {
		d.Send(IntercomAnnouncement(k.ID, k.Name, k.Version, k.Port, false, ip, 0))
	}
	for _, t := range r.tunnels() {
		if port := t.portNow(); port != 0 {
			d.Send(IntercomAnnouncement(t.id, t.name, t.version, port, t.tls, ip, 0))
		}
		if port, tls, version := t.monitorNow(); port != 0 {
			d.Send(MonitorAnnouncement(t.id, t.name, version, port, tls, ip, 0))
		}
	}
}

// AnnounceLoop keeps the gateway and the intercoms announced: every 30 s, as
// the kiosks do, and at most once a second when someone asks.
func (r *Relay) AnnounceLoop() {
	tick := time.NewTicker(mdnsQueryEvery)
	defer tick.Stop()
	var last time.Time
	for {
		select {
		case <-tick.C:
		case <-r.kick:
			if time.Since(last) < time.Second {
				continue
			}
		}
		last = time.Now()
		r.announceGateway()
		r.announceLines()
		for _, t := range r.tunnels() {
			r.announce(t, relayRecordTTL)
		}
	}
}

// OnQuery is called for every mDNS query for the kiosks' or the gateway's service.
func (r *Relay) OnQuery() {
	select {
	case r.kick <- struct{}{}:
	default:
	}
}

// Relayed lists the intercoms in the tunnel as the kiosks see them: at the
// gateway's LAN address and the intercom's port.
func (r *Relay) Relayed() []DiscoveredKiosk {
	ts := r.tunnels()
	out := make([]DiscoveredKiosk, 0, len(ts))
	if len(ts) == 0 {
		return out
	}
	ip := r.lanIP()
	if ip == nil {
		return out
	}
	now := time.Now()
	for _, t := range ts {
		t.mu.Lock()
		port := t.port
		t.mu.Unlock()
		if port == 0 {
			continue
		}
		out = append(out, DiscoveredKiosk{ID: t.id, Name: t.name, Version: t.version, Address: ip.String(),
			Port: port, TLS: t.tls, Seen: now, Relay: true})
	}
	return out
}

// AtHome asks an intercom that announced itself on the home network whether
// its tunnel still answers, and ends it if not: one whose close got lost with
// the mobile network would otherwise stay listed at the gateway, reachable by
// no one, until relayIdle. No goodbye follows; the intercom's own records stand.
func (r *Relay) AtHome(id string) {
	r.mu.Lock()
	t := r.intercoms[id]
	r.mu.Unlock()
	if t == nil || t.home.Swap(true) {
		return
	}
	go t.askAlive()
}

// askAlive pings the intercom through its tunnel once it was heard on the home
// network. A tunnel whose close got lost with the mobile network does not
// answer and ends; one that answers stays, as the intercom takes the relay on
// purpose, and relayIdle ends it should it go silent later.
func (t *tunnel) askAlive() {
	select {
	case <-t.pong: // an answer to no question of this one
	default:
	}
	if c := t.current(); c != nil && c.WriteControl(websocket.PingMessage, nil, time.Now().Add(relayWriteWait)) == nil {
		select {
		case <-t.pong:
			log.Printf("relay: intercom %q announced itself on the home network but answers through its tunnel, keeping it", t.name)
			return
		case <-t.finished:
			return
		case <-time.After(t.relay.askTime()):
		}
	}
	log.Printf("relay: intercom %q announced itself on the home network and does not answer through its tunnel, ending it", t.name)
	t.end("the intercom is on the home network")
}

// Announces is whether the gateway announces this id itself, so its own
// announcements do not come back as a kiosk.
func (r *Relay) Announces(id string) bool {
	r.mu.Lock()
	in := r.intercoms[id] != nil
	r.mu.Unlock()
	return in || r.isLine(id)
}

func (r *Relay) tunnels() []*tunnel {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*tunnel, 0, len(r.intercoms))
	for _, t := range r.intercoms {
		out = append(out, t)
	}
	return out
}

// SetPorts overrides the configuration's port range, for tests; 0, 0 lets
// the system pick any free port.
func (r *Relay) SetPorts(min, max int) {
	r.mu.Lock()
	r.portRange = &[2]int{min, max}
	r.mu.Unlock()
}

// rangeLocked is the port range in use; r.mu is held.
func (r *Relay) rangeLocked() (int, int) {
	if r.portRange != nil {
		return r.portRange[0], r.portRange[1]
	}
	if r.store == nil {
		return RelayPortMin, RelayPortMax
	}
	c := r.store.Get().Relay
	return c.PortMin, c.PortMax
}

// Reload applies a new port range: intercoms whose port lies outside it, or
// that got none, are disconnected and get a port from the new range when
// they connect again.
func (r *Relay) Reload() {
	r.mu.Lock()
	min, max := r.rangeLocked()
	var drop []*tunnel
	for _, t := range r.intercoms {
		if p := t.portNow(); min != 0 && (p < min || p > max) {
			drop = append(drop, t)
		}
	}
	r.mu.Unlock()
	for _, t := range drop {
		t.end(fmt.Sprintf("port %d is outside the new range %d-%d", t.portNow(), min, max))
	}
	// The lines come or go with the setting at once.
	go r.announceLines()
}

// listen opens a port for an intercom, the one it had before when it is free.
func (r *Relay) listen(id string) (net.Listener, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	try := func(p int) (net.Listener, int) {
		l, err := net.Listen("tcp", ":"+strconv.Itoa(p))
		if err != nil {
			return nil, 0
		}
		return l, l.Addr().(*net.TCPAddr).Port
	}
	min, max := r.rangeLocked()
	if min == 0 {
		return try(0)
	}
	taken := func(p int, others bool) bool {
		if r.used[p] {
			return true
		}
		if others {
			for intercom, q := range r.ports {
				if q == p && intercom != id {
					return true
				}
			}
		}
		return false
	}
	candidates := []int{}
	if p, ok := r.ports[id]; ok && p >= min && p <= max {
		candidates = append(candidates, p)
	}
	for _, others := range []bool{true, false} {
		for p := min; p <= max; p++ {
			if !taken(p, others) {
				candidates = append(candidates, p)
			}
		}
	}
	for _, p := range candidates {
		if r.used[p] {
			continue
		}
		if l, port := try(p); l != nil {
			r.used[port], r.ports[id] = true, port
			return l, port
		}
	}
	return nil, 0
}

func (r *Relay) release(port int) {
	r.mu.Lock()
	delete(r.used, port)
	r.mu.Unlock()
}
