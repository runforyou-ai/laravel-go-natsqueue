package natsqueue

import (
	"crypto/sha256"
	"encoding/base32"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const maxTokenLength = 120

// encodeQueue encodes a Laravel queue name into a single NATS subject token.
// Plain names up to 64 ASCII letters, digits, or '-' stay verbatim;
// other names use unpadded Base32Hex with a "q_" prefix and SHA-256 truncation beyond maxTokenLength.
func encodeQueue(name string) string {
	if len(name) > 0 && len(name) <= 64 && isPlainToken(name) {
		return name
	}
	encoded := "q_" + base32.HexEncoding.WithPadding(base32.NoPadding).EncodeToString([]byte(name))
	if len(encoded) <= maxTokenLength {
		return encoded
	}
	sum := sha256.Sum256([]byte(name))

	return encoded[:64] + "_" + hex.EncodeToString(sum[:8])
}

func consumerName(queue string) string {
	return "q_" + encodeQueue(queue)
}

func readySubject(stream, queue string) string {
	return stream + ".ready." + encodeQueue(queue)
}

func delayedSubject(stream, queue, id string) string {
	return stream + ".delayed." + encodeQueue(queue) + "." + id
}

func delayedFilter(stream, queue string) string {
	return stream + ".delayed." + encodeQueue(queue) + ".>"
}

func notifySubject(stream, queue string) string {
	return stream + ".notify." + encodeQueue(queue)
}

func purgeAPISubject(domain, stream string) string {
	if domain != "" {
		return fmt.Sprintf("$JS.%s.API.STREAM.PURGE.%s", domain, stream)
	}

	return fmt.Sprintf("$JS.API.STREAM.PURGE.%s", stream)
}

func consumerNextSubject(domain, stream, consumer string) string {
	if domain != "" {
		return fmt.Sprintf("$JS.%s.API.CONSUMER.MSG.NEXT.%s.%s", domain, stream, consumer)
	}

	return fmt.Sprintf("$JS.API.CONSUMER.MSG.NEXT.%s.%s", stream, consumer)
}

// parseAckDelivered extracts the 1-based delivery count from a JetStream $JS.ACK reply subject, defaulting to 1.
func parseAckDelivered(reply string) int {
	if !strings.HasPrefix(reply, "$JS.ACK.") {
		return 1
	}
	parts := strings.Split(reply, ".")
	var raw string
	switch {
	case len(parts) == 9:
		raw = parts[4]
	case len(parts) >= 11:
		raw = parts[6]
	default:
		return 1
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return 1
	}

	return n
}

func isPlainToken(s string) bool {
	for i := range len(s) {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-') {
			return false
		}
	}

	return true
}

func validStreamName(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-') {
			return false
		}
	}

	return true
}

// scheduleAt returns now + delay rounded up to the next whole UTC second for JetStream message scheduling.
func scheduleAt(now time.Time, delay time.Duration) time.Time {
	target := now.UTC().Add(delay)
	if target.Nanosecond() > 0 {
		target = target.Truncate(time.Second).Add(time.Second)
	}

	return target
}
