package main

import (
	"crypto/rand"
	"embed"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/rtcp"
	"github.com/pion/webrtc/v4"
)

//go:embed static
var staticFS embed.FS

const (
	writeWait  = 10 * time.Second
	pongWait   = 60 * time.Second
	pingPeriod = 25 * time.Second
)

var rtcConfig = webrtc.Configuration{
	ICEServers: []webrtc.ICEServer{{URLs: []string{"stun:stun.l.google.com:19302"}}},
}

type message struct {
	Type string          `json:"type"`
	Room string          `json:"room,omitempty"`
	Role string          `json:"role,omitempty"`
	Key  string          `json:"key,omitempty"`
	ID   int             `json:"id,omitempty"`
	Data json.RawMessage `json:"data,omitempty"`
}

type signalData struct {
	SDP       *webrtc.SessionDescription `json:"sdp,omitempty"`
	Candidate *webrtc.ICECandidateInit   `json:"candidate,omitempty"`
	Bye       bool                       `json:"bye,omitempty"`
}

type client struct {
	id     int
	role   string
	conn   *websocket.Conn
	send   chan message
	pc     *webrtc.PeerConnection
	sendMu sync.Mutex
	closed bool
}

// closeSend is safe to call from multiple paths (kick + readLoop cleanup)
// and guarantees no concurrent sendMsg can hit a closed channel.
func (c *client) closeSend() {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	if !c.closed {
		c.closed = true
		close(c.send)
	}
}

type room struct {
	mu        sync.Mutex
	host      *client
	hostPC    *webrtc.PeerConnection
	videoSSRC uint32
	lastPLI   time.Time
	tracks    []*webrtc.TrackLocalStaticRTP
	expected  int
	viewers   map[int]*client
}

type server struct {
	mu      sync.Mutex
	rooms   map[string]*room
	hostKey string
	nextID  int
}

func (s *server) room(name string) *room {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.rooms[name]
	if !ok {
		r = &room{viewers: make(map[int]*client)}
		s.rooms[name] = r
	}
	return r
}

func (s *server) newID() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextID++
	return s.nextID
}

func sendMsg(c *client, m message) {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	if c.closed {
		return
	}
	select {
	case c.send <- m:
	default: // slow or dead peer; writeLoop cleanup will follow
	}
}

func sendSignal(c *client, d signalData) {
	raw, err := json.Marshal(d)
	if err != nil {
		return
	}
	sendMsg(c, message{Type: "signal", Data: raw})
}

var upgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
	// Signaling carries no secrets beyond session descriptions and the
	// host key is checked explicitly, so any origin may connect.
	CheckOrigin: func(*http.Request) bool { return true },
}

func (s *server) handleWS(w http.ResponseWriter, req *http.Request) {
	conn, err := upgrader.Upgrade(w, req, nil)
	if err != nil {
		return
	}

	conn.SetReadLimit(1 << 20)
	conn.SetReadDeadline(time.Now().Add(pongWait))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(pongWait))
	})

	var join message
	if err := conn.ReadJSON(&join); err != nil || join.Type != "join" || join.Room == "" {
		conn.Close()
		return
	}

	c := &client{id: s.newID(), role: join.Role, conn: conn, send: make(chan message, 64)}
	go c.writeLoop()

	r := s.room(join.Room)
	switch join.Role {
	case "host":
		if join.Key != s.hostKey {
			c.send <- message{Type: "error", Data: json.RawMessage(`"bad host key"`)}
			c.closeSend()
			return
		}
		r.mu.Lock()
		if r.host != nil {
			// Tell the old page it lost the room so it stops reconnecting,
			// instead of silently dropping it (which reads as a network
			// blip and triggers an endless takeover war between tabs).
			sendMsg(r.host, message{Type: "kicked"})
			r.host.closeSend()
		}
		r.host = c
		// Tell the (re)joining host about every viewer already waiting.
		for id := range r.viewers {
			sendMsg(c, message{Type: "viewer-joined", ID: id})
		}
		r.mu.Unlock()
		log.Printf("host connected to room %q", join.Room)
	case "viewer":
		r.mu.Lock()
		r.viewers[c.id] = c
		c.send <- message{Type: "welcome", ID: c.id}
		if r.host != nil {
			sendMsg(r.host, message{Type: "viewer-joined", ID: c.id})
		}
		streamReady := r.hostPC != nil && len(r.tracks) >= r.expected && r.expected > 0
		n := len(r.viewers)
		r.mu.Unlock()
		log.Printf("viewer %d joined room %q (%d watching)", c.id, join.Room, n)
		if streamReady {
			s.connectViewer(r, c)
		}
	default:
		c.closeSend()
		return
	}

	s.readLoop(r, c)
}

func (s *server) readLoop(r *room, c *client) {
	defer func() {
		if c.role == "host" {
			r.mu.Lock()
			isCurrent := r.host == c
			if isCurrent {
				r.host = nil
			}
			r.mu.Unlock()
			if isCurrent {
				s.closeStream(r, false)
				r.mu.Lock()
				vs := viewerList(r)
				r.mu.Unlock()
				for _, v := range vs {
					sendMsg(v, message{Type: "host-left"})
				}
				log.Printf("host disconnected")
			}
		} else {
			r.mu.Lock()
			delete(r.viewers, c.id)
			if c.pc != nil {
				c.pc.Close()
				c.pc = nil
			}
			host := r.host
			r.mu.Unlock()
			if host != nil {
				sendMsg(host, message{Type: "viewer-left", ID: c.id})
			}
			log.Printf("viewer %d left", c.id)
		}
		c.closeSend()
	}()

	for {
		var m message
		if err := c.conn.ReadJSON(&m); err != nil {
			return
		}
		if m.Type != "signal" {
			continue
		}
		var d signalData
		if err := json.Unmarshal(m.Data, &d); err != nil {
			continue
		}
		if c.role == "host" {
			s.handleHostSignal(r, c, d)
		} else {
			s.handleViewerSignal(r, c, d)
		}
	}
}

func viewerList(r *room) []*client {
	vs := make([]*client, 0, len(r.viewers))
	for _, v := range r.viewers {
		vs = append(vs, v)
	}
	return vs
}

func (s *server) handleHostSignal(r *room, c *client, d signalData) {
	switch {
	case d.SDP != nil && d.SDP.Type == webrtc.SDPTypeOffer:
		s.startStream(r, c, *d.SDP)
	case d.Candidate != nil:
		r.mu.Lock()
		pc := r.hostPC
		r.mu.Unlock()
		if pc != nil {
			if err := pc.AddICECandidate(*d.Candidate); err != nil {
				log.Printf("host candidate: %v", err)
			}
		}
	case d.Bye:
		s.closeStream(r, true)
		log.Printf("host stopped the stream")
	}
}

func (s *server) handleViewerSignal(r *room, v *client, d signalData) {
	r.mu.Lock()
	pc := v.pc
	r.mu.Unlock()
	if pc == nil {
		return
	}
	switch {
	case d.SDP != nil && d.SDP.Type == webrtc.SDPTypeAnswer:
		if err := pc.SetRemoteDescription(*d.SDP); err != nil {
			log.Printf("viewer %d answer: %v", v.id, err)
		}
	case d.Candidate != nil:
		if err := pc.AddICECandidate(*d.Candidate); err != nil {
			log.Printf("viewer %d candidate: %v", v.id, err)
		}
	}
}

// startStream accepts the host's offer and begins receiving its media.
// Viewers are connected once every track from the offer has arrived.
func (s *server) startStream(r *room, c *client, offer webrtc.SessionDescription) {
	s.closeStream(r, true) // a fresh offer replaces any previous session

	pc, err := webrtc.NewPeerConnection(rtcConfig)
	if err != nil {
		log.Printf("host pc: %v", err)
		return
	}

	expected := strings.Count(offer.SDP, "\nm=audio") + strings.Count(offer.SDP, "\nm=video")

	r.mu.Lock()
	r.hostPC = pc
	r.expected = expected
	r.tracks = nil
	r.videoSSRC = 0
	r.mu.Unlock()

	pc.OnICECandidate(func(cand *webrtc.ICECandidate) {
		if cand == nil {
			return
		}
		init := cand.ToJSON()
		sendSignal(c, signalData{Candidate: &init})
	})

	pc.OnTrack(func(remote *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		local, err := webrtc.NewTrackLocalStaticRTP(remote.Codec().RTPCodecCapability, remote.ID(), remote.StreamID())
		if err != nil {
			log.Printf("local track: %v", err)
			return
		}
		r.mu.Lock()
		if remote.Kind() == webrtc.RTPCodecTypeVideo {
			r.videoSSRC = uint32(remote.SSRC())
		}
		r.tracks = append(r.tracks, local)
		ready := len(r.tracks) >= r.expected
		var vs []*client
		if ready {
			vs = viewerList(r)
		}
		r.mu.Unlock()

		log.Printf("receiving host %s (%s)", remote.Kind(), remote.Codec().MimeType)
		if ready {
			log.Printf("stream live: %d track(s), fanning out to %d viewer(s)", expected, len(vs))
			for _, v := range vs {
				s.connectViewer(r, v)
			}
		}

		buf := make([]byte, 1500)
		for {
			n, _, err := remote.Read(buf)
			if err != nil {
				return
			}
			if _, err := local.Write(buf[:n]); err != nil {
				return
			}
		}
	})

	if err := pc.SetRemoteDescription(offer); err != nil {
		log.Printf("host offer: %v", err)
		return
	}
	answer, err := pc.CreateAnswer(nil)
	if err != nil {
		log.Printf("host answer: %v", err)
		return
	}
	if err := pc.SetLocalDescription(answer); err != nil {
		log.Printf("host answer: %v", err)
		return
	}
	sendSignal(c, signalData{SDP: pc.LocalDescription()})
}

// connectViewer builds the server->viewer peer connection carrying the
// shared local tracks and sends the viewer an offer.
func (s *server) connectViewer(r *room, v *client) {
	r.mu.Lock()
	tracks := append([]*webrtc.TrackLocalStaticRTP(nil), r.tracks...)
	if v.pc != nil {
		v.pc.Close()
		v.pc = nil
	}
	r.mu.Unlock()
	if len(tracks) == 0 {
		return
	}

	pc, err := webrtc.NewPeerConnection(rtcConfig)
	if err != nil {
		log.Printf("viewer %d pc: %v", v.id, err)
		return
	}
	r.mu.Lock()
	v.pc = pc
	r.mu.Unlock()

	for _, t := range tracks {
		sender, err := pc.AddTrack(t)
		if err != nil {
			log.Printf("viewer %d add track: %v", v.id, err)
			continue
		}
		// Forward keyframe requests from this viewer up to the host.
		go func() {
			buf := make([]byte, 1600)
			for {
				n, _, err := sender.Read(buf)
				if err != nil {
					return
				}
				pkts, err := rtcp.Unmarshal(buf[:n])
				if err != nil {
					continue
				}
				for _, p := range pkts {
					switch p.(type) {
					case *rtcp.PictureLossIndication, *rtcp.FullIntraRequest:
						s.requestKeyframe(r)
					}
				}
			}
		}()
	}

	pc.OnICECandidate(func(cand *webrtc.ICECandidate) {
		if cand == nil {
			return
		}
		init := cand.ToJSON()
		sendSignal(v, signalData{Candidate: &init})
	})
	pc.OnConnectionStateChange(func(st webrtc.PeerConnectionState) {
		if st == webrtc.PeerConnectionStateConnected {
			// New decoder needs a keyframe to start rendering.
			s.requestKeyframe(r)
		}
	})

	offer, err := pc.CreateOffer(nil)
	if err != nil {
		log.Printf("viewer %d offer: %v", v.id, err)
		return
	}
	if err := pc.SetLocalDescription(offer); err != nil {
		log.Printf("viewer %d offer: %v", v.id, err)
		return
	}
	sendSignal(v, signalData{SDP: pc.LocalDescription()})
}

func (s *server) requestKeyframe(r *room) {
	r.mu.Lock()
	pc, ssrc := r.hostPC, r.videoSSRC
	if pc == nil || ssrc == 0 || time.Since(r.lastPLI) < 300*time.Millisecond {
		r.mu.Unlock()
		return
	}
	r.lastPLI = time.Now()
	r.mu.Unlock()
	pc.WriteRTCP([]rtcp.Packet{&rtcp.PictureLossIndication{MediaSSRC: ssrc}})
}

// closeStream tears down the media session, leaving signaling connections
// (and therefore the standby pages) intact.
func (s *server) closeStream(r *room, notify bool) {
	r.mu.Lock()
	pc := r.hostPC
	r.hostPC = nil
	r.tracks = nil
	r.videoSSRC = 0
	r.expected = 0
	vs := viewerList(r)
	for _, v := range vs {
		if v.pc != nil {
			v.pc.Close()
			v.pc = nil
		}
	}
	r.mu.Unlock()
	if pc != nil {
		pc.Close()
	}
	if notify {
		for _, v := range vs {
			sendSignal(v, signalData{Bye: true})
		}
	}
}

func (c *client) writeLoop() {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		c.conn.Close()
	}()
	for {
		select {
		case m, ok := <-c.send:
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				c.conn.WriteMessage(websocket.CloseMessage, nil)
				return
			}
			if err := c.conn.WriteJSON(m); err != nil {
				return
			}
		case <-ticker.C:
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func lanAddrs() []string {
	var out []string
	ifaces, _ := net.Interfaces()
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, _ := iface.Addrs()
		for _, a := range addrs {
			if ipn, ok := a.(*net.IPNet); ok && ipn.IP.To4() != nil {
				out = append(out, ipn.IP.String())
			}
		}
	}
	return out
}

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	key := flag.String("key", "", "host key (random if empty)")
	flag.Parse()

	hostKey := *key
	if hostKey == "" {
		b := make([]byte, 8)
		rand.Read(b)
		hostKey = hex.EncodeToString(b)
	}

	s := &server{rooms: make(map[string]*room), hostKey: hostKey}

	static, err := fs.Sub(staticFS, "static")
	if err != nil {
		log.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/", http.FileServer(http.FS(static)))
	mux.HandleFunc("/host", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFileFS(w, r, static, "host.html")
	})
	mux.HandleFunc("/ws", s.handleWS)

	_, port, _ := net.SplitHostPort(*addr)
	fmt.Println("Airwave is on the air (SFU mode: host encodes once, server fans out)")
	fmt.Printf("\n  Host page (you):    http://localhost:%s/host?key=%s\n", port, hostKey)
	fmt.Printf("  Viewer page:        http://<your-address>:%s/\n\n", port)
	fmt.Println("  Local addresses:", lanAddrs())

	log.Fatal(http.ListenAndServe(*addr, mux))
}
