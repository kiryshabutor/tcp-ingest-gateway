package server

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"net"

	"injest-gateway-TCP/internal/kafka"
	"injest-gateway-TCP/internal/protocol"
)

func StartServer() {
	listener, err := net.Listen("tcp", ":8080")
	if err != nil {
		panic(err)
	}
	fmt.Println("SERVER: Gateway listening on :8080...")

	for {
		conn, err := listener.Accept()
		if err != nil {
			continue
		}

		go handleConnection(conn)
	}
}

func handleConnection(conn net.Conn) {
	defer conn.Close()
	fmt.Println("SERVER: New connection accepted")

	header := make([]byte, 1)

	for {

		if _, err := io.ReadFull(conn, header); err != nil {
			if err != io.EOF {
				fmt.Printf("Read error: %v\n", err)
			}
			return // Разрыв соединения
		}

		opCode := header[0]

		switch opCode {
		case protocol.OpCodeHeartbeat:
			processHeartbeat(conn)
		case protocol.OpCodeAlarm:
			processAlarm(conn)
		case protocol.OpCodeStatus:
			processStatus(conn)
		default:
			fmt.Printf("SERVER: Unknown OpCode: 0x%x\n", opCode)
			return
		}
	}
}

func processHeartbeat(r io.Reader) {
	buf := make([]byte, 13)
	if _, err := io.ReadFull(r, buf); err != nil {
		return
	}

	deviceID := binary.BigEndian.Uint32(buf[0:4])

	latBits := binary.BigEndian.Uint32(buf[4:8])
	lat := math.Float32frombits(latBits)

	lonBits := binary.BigEndian.Uint32(buf[8:12])
	lon := math.Float32frombits(lonBits)

	battery := buf[12]

	payload := protocol.HeartbeatPayload{
		DeviceID: deviceID,
		Lat:      lat,
		Lon:      lon,
		Battery:  battery,
	}
	kafka.SendToKafka("heartbeat", payload)
}

func processAlarm(r io.Reader) {
	buf := make([]byte, 5)
	if _, err := io.ReadFull(r, buf); err != nil {
		return
	}

	deviceID := binary.BigEndian.Uint32(buf[0:4])
	errorCode := buf[4]

	payload := protocol.AlarmPayload{
		DeviceID:  deviceID,
		ErrorCode: errorCode,
	}
	kafka.SendToKafka("alarm", payload)
}

func processStatus(r io.Reader) {
	buf := make([]byte, 7)
	if _, err := io.ReadFull(r, buf); err != nil {
		return
	}

	deviceID := binary.BigEndian.Uint32(buf[0:4])
	firmware := binary.BigEndian.Uint16(buf[4:6])
	signal := buf[6]

	payload := protocol.StatusPayload{
		DeviceID:       deviceID,
		FirmwareVer:    firmware,
		SignalStrength: signal,
	}
	kafka.SendToKafka("status", payload)
}
