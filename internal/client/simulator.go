package client

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"net"
	"time"

	"injest-gateway-TCP/internal/protocol"
)

func SimulateScooter() {
	time.Sleep(1 * time.Second)
	conn, err := net.Dial("tcp", "localhost:8080")
	if err != nil {
		panic(err)
	}
	defer conn.Close()
	fmt.Println("CLIENT: Connected to Gateway")

	// 1. Отправляем HEARTBEAT

	buf := new(bytes.Buffer)
	buf.WriteByte(protocol.OpCodeHeartbeat)             // OpCode
	binary.Write(buf, binary.BigEndian, uint32(12345))  // ID
	binary.Write(buf, binary.BigEndian, float32(55.75)) // Lat
	binary.Write(buf, binary.BigEndian, float32(37.61)) // Lon
	buf.WriteByte(88)                                   // Battery
	conn.Write(buf.Bytes())
	time.Sleep(500 * time.Millisecond)

	// 2. Отправляем ALARM (Тревога!)

	buf.Reset()
	buf.WriteByte(protocol.OpCodeAlarm)
	binary.Write(buf, binary.BigEndian, uint32(12345))
	buf.WriteByte(99)
	conn.Write(buf.Bytes())
	time.Sleep(500 * time.Millisecond)

	// 3. Отправляем STATUS

	buf.Reset()
	buf.WriteByte(protocol.OpCodeStatus)
	binary.Write(buf, binary.BigEndian, uint32(12345))
	binary.Write(buf, binary.BigEndian, uint16(204))
	buf.WriteByte(15)
	conn.Write(buf.Bytes())
}
