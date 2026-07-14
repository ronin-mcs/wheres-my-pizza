package logging

import (
	"crypto/rand"
	"encoding/hex"
)

func NewRequestID() string {
	var bytes [16]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "unknown"
	}

	return hex.EncodeToString(bytes[:])
}
