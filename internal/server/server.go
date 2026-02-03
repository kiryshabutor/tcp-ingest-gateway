package server

import (
	"encoding/binary"
	"fmt"
	"math"
	"net"
	"sync"

	"injest-gateway-TCP/internal/kafka"
	"injest-gateway-TCP/internal/protocol"
)

const bufferSize = 4096

var bufferPool = sync.Pool{
	New: func() interface{} {
		buf := make([]byte, bufferSize)
		return &buf
	},
}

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

	bufPtr := bufferPool.Get().(*[]byte)
	defer bufferPool.Put(bufPtr)

	buf := *bufPtr
	head, tail := 0, 0

	for {
		if tail == cap(buf) {
			if head > 0 {
				copy(buf, buf[head:tail])
				tail -= head
				head = 0
			} else {
				fmt.Println("SERVER: Packet too large, closing connection")
				return
			}
		}

		n, err := conn.Read(buf[tail:cap(buf)])
		if err != nil {
			return
		}
		tail += n

		for {
			data := buf[head:tail]
			if len(data) == 0 {
				break
			}

			packetLen := getPacketLength(data)
			if packetLen == 0 {
				fmt.Printf("SERVER: Unknown OpCode or insufficient data: 0x%x\n", data[0])
				return
			}

			if len(data) < packetLen {
				break
			}

			fullPacket := data[:packetLen]
			processPacket(fullPacket)
			head += packetLen
		}

		if head == tail {
			head = 0
			tail = 0
		}
	}
}

func getPacketLength(data []byte) int {
	if len(data) < 1 {
		return 0
	}
	switch data[0] {
	case protocol.OpCodeHeartbeat:
		return 1 + 13 // OpCode + DeviceID(4) + Lat(4) + Lon(4) + Battery(1)
	case protocol.OpCodeAlarm:
		return 1 + 5 // OpCode + DeviceID(4) + ErrorCode(1)
	case protocol.OpCodeStatus:
		return 1 + 7 // OpCode + DeviceID(4) + Firmware(2) + Signal(1)
	default:
		return 0
	}
}

func processPacket(packet []byte) {
	if len(packet) < 1 {
		return
	}
	opCode := packet[0]
	payload := packet[1:]

	switch opCode {
	case protocol.OpCodeHeartbeat:
		processHeartbeat(payload)
	case protocol.OpCodeAlarm:
		processAlarm(payload)
	case protocol.OpCodeStatus:
		processStatus(payload)
	}
}

func processHeartbeat(data []byte) {
	if len(data) < 13 {
		return
	}
	deviceID := binary.BigEndian.Uint32(data[0:4])
	latBits := binary.BigEndian.Uint32(data[4:8])
	lat := math.Float32frombits(latBits)
	lonBits := binary.BigEndian.Uint32(data[8:12])
	lon := math.Float32frombits(lonBits)
	battery := data[12]

	payload := protocol.HeartbeatPayload{
		DeviceID: deviceID,
		Lat:      lat,
		Lon:      lon,
		Battery:  battery,
	}
	kafka.SendToKafka("heartbeat", payload)
}

func processAlarm(data []byte) {
	if len(data) < 5 {
		return
	}
	deviceID := binary.BigEndian.Uint32(data[0:4])
	errorCode := data[4]

	payload := protocol.AlarmPayload{
		DeviceID:  deviceID,
		ErrorCode: errorCode,
	}
	kafka.SendToKafka("alarm", payload)
}

func processStatus(data []byte) {
	if len(data) < 7 {
		return
	}
	deviceID := binary.BigEndian.Uint32(data[0:4])
	firmware := binary.BigEndian.Uint16(data[4:6])
	signal := data[6]

	payload := protocol.StatusPayload{
		DeviceID:       deviceID,
		FirmwareVer:    firmware,
		SignalStrength: signal,
	}
	kafka.SendToKafka("status", payload)
}
