package proto

import (
	"encoding"
	"fmt"
	"net"
	"reflect"
	"time"

	"github.com/redis/go-redis/v9/internal/util"
)

// Scan parses bytes `b` to `v` with appropriate type.
//
//nolint:gocyclo
func Scan(b []byte, v any) error {
	switch v := v.(type) {
	case nil:
		return fmt.Errorf("redis: Scan(nil)")
	case *string:
		*v = util.BytesToString(b)
		return nil
	case *[]byte:
		dest := make([]byte, len(b))
		copy(dest, b)
		*v = dest
		return nil
	case *int:
		n, err := util.Atoi(b)
		if err != nil {
			return err
		}
		*v = n
		return nil
	case *int8:
		n, err := util.ParseInt(b, 10, 8)
		if err != nil {
			return err
		}
		*v = int8(n)
		return nil
	case *int16:
		n, err := util.ParseInt(b, 10, 16)
		if err != nil {
			return err
		}
		*v = int16(n)
		return nil
	case *int32:
		n, err := util.ParseInt(b, 10, 32)
		if err != nil {
			return err
		}
		*v = int32(n)
		return nil
	case *int64:
		n, err := util.ParseInt(b, 10, 64)
		if err != nil {
			return err
		}
		*v = n
		return nil
	case *uint:
		n, err := util.ParseUint(b, 10, 0)
		if err != nil {
			return err
		}
		*v = uint(n)
		return nil
	case *uint8:
		n, err := util.ParseUint(b, 10, 8)
		if err != nil {
			return err
		}
		*v = uint8(n)
		return nil
	case *uint16:
		n, err := util.ParseUint(b, 10, 16)
		if err != nil {
			return err
		}
		*v = uint16(n)
		return nil
	case *uint32:
		n, err := util.ParseUint(b, 10, 32)
		if err != nil {
			return err
		}
		*v = uint32(n)
		return nil
	case *uint64:
		n, err := util.ParseUint(b, 10, 64)
		if err != nil {
			return err
		}
		*v = n
		return nil
	case *float32:
		n, err := util.ParseFloat(b, 32)
		if err != nil {
			return err
		}
		*v = float32(n)
		return err
	case *float64:
		n, err := util.ParseFloat(b, 64)
		if err != nil {
			return err
		}
		*v = n
		return nil
	case *bool:
		*v = len(b) == 1 && b[0] == '1'
		return nil
	case *time.Time:
		tm, err := time.Parse(time.RFC3339Nano, util.BytesToString(b))
		if err != nil {
			return err
		}
		*v = tm
		return nil
	case *time.Duration:
		n, err := util.ParseInt(b, 10, 64)
		if err != nil {
			return err
		}
		*v = time.Duration(n)
		return nil
	case encoding.BinaryUnmarshaler:
		dest := make([]byte, len(b))
		copy(dest, b)
		return v.UnmarshalBinary(dest)
	case *net.IP:
		dest := make(net.IP, len(b))
		copy(dest, b)
		*v = dest
		return nil
	default:
		return fmt.Errorf(
			"redis: can't unmarshal %T (consider implementing BinaryUnmarshaler)", v)
	}
}

func ScanSlice(data []string, slice any) error {
	v := reflect.ValueOf(slice)
	if !v.IsValid() {
		return fmt.Errorf("redis: ScanSlice(nil)")
	}
	if v.Kind() != reflect.Pointer {
		return fmt.Errorf("redis: ScanSlice(non-pointer %T)", slice)
	}
	v = v.Elem()
	if v.Kind() != reflect.Slice {
		return fmt.Errorf("redis: ScanSlice(non-slice %T)", slice)
	}

	elemType := v.Type().Elem()
	isPtr := elemType.Kind() == reflect.Pointer
	for i, s := range data {
		if v.Len() == v.Cap() {
			grow := 1
			// Finish with one growth when the remainder fits a bounded
			// hint. Keep early errors and larger scans on the lazy path.
			if i >= 8 {
				maxGrow := 1024
				if size := elemType.Size(); size > 64 {
					maxGrow = int(max(1, (64<<10)/size))
				}
				if remaining := len(data) - i; remaining <= maxGrow {
					grow = remaining
				}
			}
			v.Grow(grow)
		}
		v.SetLen(v.Len() + 1)
		elem := v.Index(v.Len() - 1)
		if isPtr {
			if elem.IsNil() {
				elem.Set(reflect.New(elemType.Elem()))
			}
			elem = elem.Elem()
		}
		if err := Scan(util.StringToBytes(s), elem.Addr().Interface()); err != nil {
			return fmt.Errorf("redis: ScanSlice index=%d value=%q failed: %w", i, s, err)
		}
	}

	return nil
}
