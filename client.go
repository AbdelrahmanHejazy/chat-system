package main

// Client represents a single connected chat user. It has no networking
// of its own — it is just a name plus a channel the server uses to push
// messages to it. The goroutine that ranges over `send` (started in
// server.go) is what "is" this client from a concurrency point of view.
type Client struct {
	name string
	send chan string
}

// Message is a chat message a client wants broadcast to everyone else.
type Message struct {
	from string
	text string
}

// joinRequest/joinResult implement a synchronous request/response over a
// channel: the terminal UI needs to know immediately whether a username
// was accepted or rejected (e.g. duplicate name), so plain "fire and
// forget" channels aren't enough for joining.
type joinRequest struct {
	name     string
	resultCh chan joinResult
}

type joinResult struct {
	client *Client
	err    error
}
