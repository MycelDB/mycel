package model

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"sort"
	"strconv"
)

// CanonicalEqual defines logical equality for mutation no-op detection. Map
// order and concrete numeric Go types do not affect equality; array order does.
func CanonicalEqual(left, right any) bool {
	return canonicalValueEqual(reflect.ValueOf(left), reflect.ValueOf(right))
}

func canonicalValueEqual(left, right reflect.Value) bool {
	left = unwrapCanonicalValue(left)
	right = unwrapCanonicalValue(right)
	if !left.IsValid() || !right.IsValid() {
		return !left.IsValid() && !right.IsValid()
	}
	if leftNumber, ok := canonicalNumber(left); ok {
		rightNumber, rightOK := canonicalNumber(right)
		return rightOK && leftNumber.Cmp(rightNumber) == 0
	}
	if left.Kind() != right.Kind() {
		return false
	}
	switch left.Kind() {
	case reflect.Bool:
		return left.Bool() == right.Bool()
	case reflect.String:
		return left.String() == right.String()
	case reflect.Slice, reflect.Array:
		if left.Len() != right.Len() {
			return false
		}
		for i := 0; i < left.Len(); i++ {
			if !canonicalValueEqual(left.Index(i), right.Index(i)) {
				return false
			}
		}
		return true
	case reflect.Map:
		if left.Type().Key().Kind() != reflect.String || right.Type().Key().Kind() != reflect.String || left.Len() != right.Len() {
			return false
		}
		for _, key := range left.MapKeys() {
			rightValue := right.MapIndex(reflect.ValueOf(key.String()).Convert(right.Type().Key()))
			if !rightValue.IsValid() || !canonicalValueEqual(left.MapIndex(key), rightValue) {
				return false
			}
		}
		return true
	default:
		return reflect.DeepEqual(left.Interface(), right.Interface())
	}
}

func unwrapCanonicalValue(value reflect.Value) reflect.Value {
	for value.IsValid() && (value.Kind() == reflect.Interface || value.Kind() == reflect.Pointer) {
		if value.IsNil() {
			return reflect.Value{}
		}
		value = value.Elem()
	}
	return value
}

func canonicalNumber(value reflect.Value) (*big.Rat, bool) {
	var text string
	switch value.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		text = strconv.FormatInt(value.Int(), 10)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		text = strconv.FormatUint(value.Uint(), 10)
	case reflect.Float32, reflect.Float64:
		f := value.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, false
		}
		text = strconv.FormatFloat(f, 'g', -1, value.Type().Bits())
	default:
		if value.IsValid() && value.CanInterface() {
			if number, ok := value.Interface().(json.Number); ok {
				text = number.String()
			} else {
				return nil, false
			}
		} else {
			return nil, false
		}
	}
	number, ok := new(big.Rat).SetString(text)
	return number, ok
}

// CanonicalFingerprint returns a deterministic SHA-256 fingerprint using the
// same map and numeric normalization as CanonicalEqual.
func CanonicalFingerprint(value any) (string, error) {
	var buffer bytes.Buffer
	if err := appendCanonical(&buffer, reflect.ValueOf(value)); err != nil {
		return "", err
	}
	sum := sha256.Sum256(buffer.Bytes())
	return hex.EncodeToString(sum[:]), nil
}

func appendCanonical(buffer *bytes.Buffer, value reflect.Value) error {
	value = unwrapCanonicalValue(value)
	if !value.IsValid() {
		buffer.WriteString("null")
		return nil
	}
	if number, ok := canonicalNumber(value); ok {
		buffer.WriteString("n:")
		buffer.WriteString(number.RatString())
		return nil
	}
	switch value.Kind() {
	case reflect.Bool:
		fmt.Fprintf(buffer, "b:%t", value.Bool())
	case reflect.String:
		raw, _ := json.Marshal(value.String())
		buffer.WriteString("s:")
		buffer.Write(raw)
	case reflect.Slice, reflect.Array:
		buffer.WriteByte('[')
		for i := 0; i < value.Len(); i++ {
			if i > 0 {
				buffer.WriteByte(',')
			}
			if err := appendCanonical(buffer, value.Index(i)); err != nil {
				return err
			}
		}
		buffer.WriteByte(']')
	case reflect.Map:
		if value.Type().Key().Kind() != reflect.String {
			return fmt.Errorf("canonical map key type %s is not string", value.Type().Key())
		}
		keys := make([]string, 0, value.Len())
		for _, key := range value.MapKeys() {
			keys = append(keys, key.String())
		}
		sort.Strings(keys)
		buffer.WriteByte('{')
		for i, key := range keys {
			if i > 0 {
				buffer.WriteByte(',')
			}
			raw, _ := json.Marshal(key)
			buffer.Write(raw)
			buffer.WriteByte(':')
			if err := appendCanonical(buffer, value.MapIndex(reflect.ValueOf(key).Convert(value.Type().Key()))); err != nil {
				return err
			}
		}
		buffer.WriteByte('}')
	default:
		raw, err := json.Marshal(value.Interface())
		if err != nil {
			return err
		}
		buffer.WriteString("j:")
		buffer.Write(raw)
	}
	return nil
}
