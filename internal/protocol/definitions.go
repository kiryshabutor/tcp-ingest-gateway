package protocol

const (
	OpCodeHeartbeat = 0x01 // Регулярный пакет (ID, GPS, Батарея)
	OpCodeAlarm     = 0x02 // Тревога (ID, Код ошибки)
	OpCodeStatus    = 0x03 // Статус (ID, Версия прошивки, Сигнал)
)

//easyjson:json
type HeartbeatPayload struct {
	DeviceID uint32  `json:"device_id"`
	Lat      float32 `json:"lat"`
	Lon      float32 `json:"lon"`
	Battery  uint8   `json:"battery_pct"`
}

//easyjson:json
type AlarmPayload struct {
	DeviceID  uint32 `json:"device_id"`
	ErrorCode uint8  `json:"error_code"`
}

//easyjson:json
type StatusPayload struct {
	DeviceID       uint32 `json:"device_id"`
	FirmwareVer    uint16 `json:"firmware_ver"`
	SignalStrength uint8  `json:"signal_dbm"`
}

//easyjson:json
type HeartbeatPacket struct {
	Type      string           `json:"type"`
	Timestamp int64            `json:"ts"`
	Payload   HeartbeatPayload `json:"payload"`
}

//easyjson:json
type AlarmPacket struct {
	Type      string       `json:"type"`
	Timestamp int64        `json:"ts"`
	Payload   AlarmPayload `json:"payload"`
}

//easyjson:json
type StatusPacket struct {
	Type      string        `json:"type"`
	Timestamp int64         `json:"ts"`
	Payload   StatusPayload `json:"payload"`
}
