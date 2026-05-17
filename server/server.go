package server

import (
	"encoding/json"
	"fmt"
	"io"
	"net"

	"minirpc/codec"
)

type Handler func([]byte) ([]byte, error)
type Methods map[string]Handler

type RequestArg struct {
	ID      uint8  `json:"id"`
	Method  string `json:"method"`
	Payload []byte `json:"payload"`
}

type ResponseArg struct {
	ID     uint8  `json:"id"`
	Method string `json:"method"`
	Result string `json:"result"`
	Error  string `json:"error"`
}

// StartServer 启动 RPC 服务端
func StartServer(addr string, methods Methods) error {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer listener.Close()
	fmt.Printf("[服务端] 监听 %s\n", addr)

	for {
		conn, err := listener.Accept()
		if err != nil {
			continue
		}
		go handleConn(conn, methods)
	}
}

// 处理连接
func handleConn(conn net.Conn, methods Methods) {
	defer conn.Close()
	fmt.Printf("[服务端] 新连接: %s\n", conn.RemoteAddr())

	for {
		msgType, body, err := codec.ReadMessage(conn)
		if err != nil {
			if err != io.EOF {
				fmt.Printf("[服务端] 读取错误: %v\n", err)
			}
			return
		}

		switch msgType {
		case codec.TypeRequest:
			var req RequestArg
			if err := json.Unmarshal(body, &req); err != nil {
				continue
			}

			handler, ok := methods[req.Method]
			var resp ResponseArg
			resp.ID = req.ID
			resp.Method = req.Method

			if !ok {
				resp.Error = fmt.Sprintf("未知方法: %s", req.Method)
			} else if result, err := handler(req.Payload); err != nil {
				resp.Error = err.Error()
			} else {
				resp.Result = string(result)
			}

			respData, _ := json.Marshal(resp)
			codec.WriteMessage(conn, codec.TypeResponse, respData)

		case codec.TypeHeartbeat:
			codec.WriteMessage(conn, codec.TypeResponse,
				[]byte(`{"result":"pong"}`))
		}
	}
}
