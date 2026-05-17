package main

import (
	"fmt"
	"time"

	"minirpc/client"
	"minirpc/server"
)

func main() {
	// 注册方法
	methods := server.Methods{
		"square": func(data []byte) ([]byte, error) {
			var n int
			fmt.Sscanf(string(data), "%d", &n)
			return []byte(fmt.Sprintf("%d", n*n)), nil
		},
		"print": func(data []byte) ([]byte, error) {
			fmt.Printf("[服务端] 收到消息: %s\n", string(data))
			return []byte("ok"), nil
		},
	}

	// 启动服务端（后台）
	go func() {
		if err := server.StartServer(":8080", methods); err != nil {
			fmt.Printf("服务端启动失败: %v\n", err)
		}
	}()
	time.Sleep(200 * time.Millisecond)

	// 创建客户端
	c, err := client.Connect(":8080")
	if err != nil {
		panic(err)
	}

	// 远程调用
	result, err := c.Call("square", []byte("42"))
	if err != nil {
		fmt.Printf("调用失败: %v\n", err)
	} else {
		fmt.Printf("square(42) = %s\n", result)
	}

	c.Call("print", []byte("Hello from client!"))
	c.Pong()

	time.Sleep(3 * time.Second)
}
