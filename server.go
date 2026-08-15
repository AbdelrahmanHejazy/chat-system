package main

import (
	"fmt"
	"sort"
	"sync"
)

// Server owns the set of connected clients and is the only thing that
// coordinates communication between them. All communication in and out
// of the server happens over channels (register, unregister, broadcast).
// The clients map is the one piece of state that is genuinely shared
// across goroutines (the run loop writes it, the terminal UI reads it),
// so it is guarded by mu. printMu is a second, separate mutex used only
// to stop concurrent goroutines from interleaving their stdout writes.
type Server struct {
	mu      sync.Mutex
	clients map[string]*Client

	register   chan joinRequest
	unregister chan string
	broadcast  chan Message
	done       chan struct{}

	wg      sync.WaitGroup
	printMu sync.Mutex
}

func NewServer() *Server {
	return &Server{
		clients:    make(map[string]*Client),
		register:   make(chan joinRequest),
		unregister: make(chan string),
		broadcast:  make(chan Message),
		done:       make(chan struct{}),
	}
}

// Run is the server's single event loop. It processes exactly one event
// at a time via select, which is what makes join/leave/message handling
// safe without needing a lock for the loop's own logic.
func (s *Server) Run() {
	s.wg.Add(1)
	defer s.wg.Done()

	for {
		select {
		case req := <-s.register:
			s.handleJoin(req)
		case name := <-s.unregister:
			s.handleLeave(name)
		case m := <-s.broadcast:
			s.broadcastMessage(m.text, m.from)
		case <-s.done:
			s.shutdownAllClients()
			return
		}
	}
}

func (s *Server) handleJoin(req joinRequest) {
	s.mu.Lock()
	if _, exists := s.clients[req.name]; exists {
		s.mu.Unlock()
		req.resultCh <- joinResult{nil, fmt.Errorf("username %q is already taken", req.name)}
		return
	}
	c := &Client{name: req.name, send: make(chan string, 100)}
	s.clients[req.name] = c
	s.mu.Unlock()

	req.resultCh <- joinResult{c, nil}
	s.startClientListener(c)
	s.broadcastMessage(fmt.Sprintf("User %s joined the chat.", c.name), c.name)
}

func (s *Server) handleLeave(name string) {
	s.mu.Lock()
	c, ok := s.clients[name]
	if ok {
		delete(s.clients, name)
	}
	s.mu.Unlock()

	if !ok {
		return
	}
	close(c.send) // lets that client's listener goroutine exit cleanly
	s.broadcastMessage(fmt.Sprintf("User %s left the chat.", name), name)
}

func (s *Server) broadcastMessage(text, exclude string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for name, c := range s.clients {
		if name == exclude {
			continue
		}
		select {
		case c.send <- text:
		default:
			// client's buffer is full; drop rather than block the server loop
		}
	}
}

// startClientListener launches the goroutine that represents this client
// being "connected": it waits on its own channel and prints messages the
// instant they arrive, independently of whatever the terminal menu is
// currently doing.
func (s *Server) startClientListener(c *Client) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for msg := range c.send {
			s.SafePrintf("\n[%s received] %s\n", c.name, msg)
		}
	}()
}

func (s *Server) shutdownAllClients() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for name, c := range s.clients {
		close(c.send)
		delete(s.clients, name)
	}
}

// ---------------------------------------------------------------------
// Public API used by the terminal UI in main.go
// ---------------------------------------------------------------------

// Join registers a new user and blocks until the server confirms
// acceptance or rejection (e.g. duplicate username).
func (s *Server) Join(name string) (*Client, error) {
	resultCh := make(chan joinResult)
	s.register <- joinRequest{name: name, resultCh: resultCh}
	res := <-resultCh
	return res.client, res.err
}

// Leave removes a user if they exist, returning false if they don't.
func (s *Server) Leave(name string) bool {
	if !s.UserExists(name) {
		return false
	}
	s.unregister <- name
	return true
}

// SendAs broadcasts a message on behalf of an existing user.
func (s *Server) SendAs(name, text string) bool {
	if !s.UserExists(name) {
		return false
	}
	s.broadcast <- Message{from: name, text: text}
	return true
}

func (s *Server) UserExists(name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.clients[name]
	return ok
}

func (s *Server) ListUsers() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	names := make([]string, 0, len(s.clients))
	for name := range s.clients {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// Shutdown disconnects every client and blocks until the run loop and
// every client listener goroutine has actually exited, so the caller
// can be sure nothing is left running before the program terminates.
func (s *Server) Shutdown() {
	close(s.done)
	s.wg.Wait()
}

// SafePrintln/SafePrintf serialize stdout writes across goroutines so
// messages arriving concurrently from different clients don't get
// garbled together on screen.
func (s *Server) SafePrintln(a ...interface{}) {
	s.printMu.Lock()
	defer s.printMu.Unlock()
	fmt.Println(a...)
}

func (s *Server) SafePrintf(format string, a ...interface{}) {
	s.printMu.Lock()
	defer s.printMu.Unlock()
	fmt.Printf(format, a...)
}
