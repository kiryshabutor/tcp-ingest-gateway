package main

import (
	"time"

	"injest-gateway-TCP/internal/client"
	"injest-gateway-TCP/internal/server"
)

func main() {

	go server.StartServer()

	client.SimulateScooter()

	time.Sleep(2 * time.Second)
}
