package client

import (
	"encoding/json"
	"fmt"
	"net"
	"sync"
	"time"

	"minirpc/codec"
	"minirpc/server"
)

type responseMsg struct {
	content string
	err     error
}

type Client struct {
	conn      net.Conn
	writeCh   chan Message
	pending   map[uint8]chan responseMsg
	pendingMu sync.Mutex
	reqID     uint8
	done      chan struct{}
}

type Message struct {
	Type byte
	Body []byte
}

func Connect(addr string) (*Client, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	c := &Client{
		conn:    conn,
		writeCh: make(chan Message, 64),
		pending: make(map[uint8]chan responseMsg),
		done:    make(chan struct{}),
	}
	go c.readLoop()
	go c.writeLoop()
	return c, nil
}

func (c *Client) readLoop() {
	defer close(c.done)
	for {
		msgType, body, err := codec.ReadMessage(c.conn)
		if err != nil {
			c.failAllPending(err)
			return
		}
		if msgType != codec.TypeResponse {
			continue
		}
		var resp server.ResponseArg
		if err := json.Unmarshal(body, &resp); err != nil {
			continue
		}
		c.pendingMu.Lock()
		ch, ok := c.pending[resp.ID]
		if ok {
			delete(c.pending, resp.ID)
		}
		c.pendingMu.Unlock()
		if ok {
			select {
			case ch <- responseMsg{content: resp.Result, err: nil}:
			default:
			}
		}
	}
}

func (c *Client) writeLoop() {
	for msg := range c.writeCh {
		codec.WriteMessage(c.conn, msg.Type, msg.Body)
	}
}

func (c *Client) Call(method string, payload []byte) ([]byte, error) {
	c.pendingMu.Lock()
	id := c.reqID
	c.reqID++
	respCh := make(chan responseMsg, 1)
	c.pending[id] = respCh
	c.pendingMu.Unlock()

	req := server.RequestArg{ID: id, Method: method, Payload: payload}
	reqData, _ := json.Marshal(req)

	select {
	case c.writeCh <- Message{Type: codec.TypeRequest, Body: reqData}:
	case <-c.done:
		return nil, fmt.Errorf("客户端已关闭")
	}

	select {
	case resp := <-respCh:
		return []byte(resp.content), resp.err
	case <-time.After(5 * time.Second):
		return nil, fmt.Errorf("请求超时")
	case <-c.done:
		return nil, fmt.Errorf("客户端已关闭")
	}
}

func (c *Client) Pong() {
	select {
	case c.writeCh <- Message{Type: codec.TypeHeartbeat, Body: nil}:
	case <-c.done:
	}
}

func (c *Client) failAllPending(err error) {
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	for id, ch := range c.pending {
		ch <- responseMsg{err: err}
		delete(c.pending, id)
	}
}
