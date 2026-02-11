package main

import (
	"injest-gateway-TCP/internal/client"
	"injest-gateway-TCP/internal/kafka"
	"injest-gateway-TCP/internal/server"
)

func main() {
	producer := kafka.NewProducer("scooter-events")
	go client.SimulateScooter()
	server.StartServer(producer)
}
