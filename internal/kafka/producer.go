package kafka

import (
	"encoding/json"
	"fmt"
	"time"

	"injest-gateway-TCP/internal/protocol"
)

func SendToKafka(topic string, data interface{}) {
	packet := protocol.ScooterPacket{
		Type:      topic,
		Timestamp: time.Now().Unix(),
		Payload:   data,
	}

	jsonData, _ := json.Marshal(packet)
	fmt.Printf("KAFKA [%s]: %s\n", topic, string(jsonData))
}
