package eventdata

import (
	"errors"
	"fmt"
	"strings"

	"github.com/goccy/go-json"
)

// ValidateObject accepts a JSON object whose root owns no reserved key. Stored
// application data keeps its bytes, so this never decodes values into a map.
func ValidateObject(data string) error {
	if !json.Valid([]byte(data)) {
		return errors.New("event data is not valid JSON")
	}
	if !strings.HasPrefix(strings.TrimLeft(data, " \t\r\n"), "{") {
		return errors.New("event data must be an object")
	}
	key, reserved, err := reservedRootKey(data)
	if err != nil {
		return err
	}
	if reserved {
		return fmt.Errorf("top-level field %q is reserved for Orisun (prefix __)", key)
	}
	return nil
}

func reservedRootKey(data string) (reservedKey string, reserved bool, err error) {
	err = VisitRootMembers(data, func(key, _ string) bool {
		if IsReservedKey(key) {
			reservedKey, reserved = key, true
		}
		return !reserved
	})
	return reservedKey, reserved, err
}

// VisitRootMembers calls visit with each decoded key and raw value at the root
// of an already validated object, in document order and including duplicates. It
// stops early when visit returns false.
func VisitRootMembers(data string, visit func(key, value string) bool) error {
	depth, expectKey := 0, false
	key, valueStart := "", -1
	for i := 0; i < len(data); i++ {
		switch data[i] {
		case '{':
			depth++
			expectKey = depth == 1
		case '[':
			depth++
		case '}', ']', ',':
			if depth == 1 && valueStart >= 0 {
				if !visit(key, strings.Trim(data[valueStart:i], " \t\r\n")) {
					return nil
				}
				valueStart = -1
			}
			if data[i] == ',' {
				expectKey = depth == 1
			} else {
				depth--
			}
		case ':':
			if depth == 1 {
				valueStart = i + 1
			}
		case '"':
			start := i + 1
			for i++; data[i] != '"'; i++ {
				if data[i] == '\\' {
					i++
				}
			}
			if !expectKey {
				continue
			}
			expectKey = false
			key = data[start:i]
			if strings.IndexByte(key, '\\') >= 0 {
				// Escapes can spell a reserved prefix, as in "\u005f_eventId".
				if err := json.Unmarshal([]byte(data[start-1:i+1]), &key); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
