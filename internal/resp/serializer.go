package resp

import (
	"fmt"
	"strings"
)

type RespType byte

const (
	TypeSimpleString RespType = '+'
	TypeError        RespType = '-'
	TypeInteger      RespType = ':'
	TypeBulkString   RespType = '$'
	TypeArray        RespType = '*'
)

type RespValue struct {
	typ   RespType
	str   string
	num   int
	array []RespValue
	null  bool
}

func (v RespValue) Type() RespType { return v.typ }
func (v RespValue) Str() string    { return v.str }

func EncodeRESP(v RespValue) []byte {
	switch v.typ {
	case TypeSimpleString:
		return []byte("+" + v.str + "\r\n")

	case TypeError:
		return []byte("-" + v.str + "\r\n")

	case TypeInteger:
		return []byte(fmt.Sprintf(":%d\r\n", v.num))

	case TypeBulkString:
		if v.null {
			return []byte("$-1\r\n")
		}
		return []byte(fmt.Sprintf("$%d\r\n%s\r\n", len(v.str), v.str))

	case TypeArray:
		if v.null {
			return []byte("*-1\r\n")
		}
		var sb strings.Builder
		sb.WriteString(fmt.Sprintf("*%d\r\n", len(v.array)))
		for _, elem := range v.array {
			sb.Write(EncodeRESP(elem))
		}
		return []byte(sb.String())

	default:
		return []byte("-ERR unknown response type\r\n")
	}
}

func SimpleString(s string) RespValue  { return RespValue{typ: TypeSimpleString, str: s} }
func ErrResponse(msg string) RespValue { return RespValue{typ: TypeError, str: "ERR " + msg} }
func RawError(msg string) RespValue    { return RespValue{typ: TypeError, str: msg} }
func Integer(n int) RespValue          { return RespValue{typ: TypeInteger, num: n} }
func BulkString(s string) RespValue    { return RespValue{typ: TypeBulkString, str: s} }
func NullBulk() RespValue              { return RespValue{typ: TypeBulkString, null: true} }
func NullArray() RespValue             { return RespValue{typ: TypeArray, null: true} }

func Array(items []RespValue) RespValue { return RespValue{typ: TypeArray, array: items} }

func BulkArray(items []string) RespValue {
	elm := make([]RespValue, len(items))
	for i, item := range items {
		elm[i] = BulkString(item)
	}
	return Array(elm)
}
