package kafka

import (
	"fmt"
	"sync"
	"time"

	"injest-gateway-TCP/internal/protocol"

	"github.com/mailru/easyjson/jwriter"
)

// writerPool reuses EasyJSON writers to minimize allocations
var writerPool = sync.Pool{
	New: func() interface{} {
		return &jwriter.Writer{}
	},
}

func SendHeartbeat(deviceID uint32, lat, lon float32, battery uint8) {
	packet := protocol.HeartbeatPacket{
		Type:      "heartbeat",
		Timestamp: time.Now().Unix(),
		Payload: protocol.HeartbeatPayload{
			DeviceID: deviceID,
			Lat:      lat,
			Lon:      lon,
			Battery:  battery,
		},
	}

	w := writerPool.Get().(*jwriter.Writer)
	packet.MarshalEasyJSON(w)
	data, _ := w.BuildBytes()
	fmt.Printf("KAFKA [heartbeat]: %s\n", string(data))
	writerPool.Put(w)
}

func SendAlarm(deviceID uint32, errorCode uint8) {
	packet := protocol.AlarmPacket{
		Type:      "alarm",
		Timestamp: time.Now().Unix(),
		Payload: protocol.AlarmPayload{
			DeviceID:  deviceID,
			ErrorCode: errorCode,
		},
	}

	w := writerPool.Get().(*jwriter.Writer)
	packet.MarshalEasyJSON(w)
	data, _ := w.BuildBytes()
	fmt.Printf("KAFKA [alarm]: %s\n", string(data))
	writerPool.Put(w)
}

func SendStatus(deviceID uint32, firmware uint16, signal uint8) {
	packet := protocol.StatusPacket{
		Type:      "status",
		Timestamp: time.Now().Unix(),
		Payload: protocol.StatusPayload{
			DeviceID:       deviceID,
			FirmwareVer:    firmware,
			SignalStrength: signal,
		},
	}

	w := writerPool.Get().(*jwriter.Writer)
	packet.MarshalEasyJSON(w)
	data, _ := w.BuildBytes()
	fmt.Printf("KAFKA [status]: %s\n", string(data))
	writerPool.Put(w)
}
