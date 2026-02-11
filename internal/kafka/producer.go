package kafka

import (
	"context"
	"log"
	"sync"
	"time"

	"injest-gateway-TCP/internal/protocol"

	"github.com/mailru/easyjson/jwriter"
	"github.com/segmentio/kafka-go"
)

type Producer struct {
	writer *kafka.Writer
}

func NewProducer(topic string) *Producer {
	return &Producer{
		writer: &kafka.Writer{
			Addr:                   kafka.TCP("kafka:9092"),
			Topic:                  topic,
			AllowAutoTopicCreation: true,
			Async:                  true,
			Completion: func(msgs []kafka.Message, err error) {
				if err != nil {
					log.Println("PRODUCER: Error writing message:", err)
				} else {
					log.Println("PRODUCER: Message sent successfully")
				}
			},
		},
	}
}

// writerPool reuses EasyJSON writers to minimize allocations
var writerPool = sync.Pool{
	New: func() interface{} {
		return &jwriter.Writer{}
	},
}

func (p *Producer) SendHeartbeat(deviceID uint32, lat, lon float32, battery uint8) {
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
	p.writer.WriteMessages(context.Background(), kafka.Message{
		Value: data,
	})
	writerPool.Put(w)
}

func (p *Producer) SendAlarm(deviceID uint32, errorCode uint8) {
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
	p.writer.WriteMessages(context.Background(), kafka.Message{
		Value: data,
	})
	writerPool.Put(w)
}

func (p *Producer) SendStatus(deviceID uint32, firmware uint16, signal uint8) {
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
	p.writer.WriteMessages(context.Background(), kafka.Message{
		Value: data,
	})
	writerPool.Put(w)
}
