package resp

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
)

const MaxBulkSize int64 = 64 * 1024 * 1024
const MaxArrayLen int64 = 1024 * 1024

const SimpleString byte = '+'
const Error byte = '-'
const Integer byte = ':'
const BulkString byte = '$'
const Array byte = '*'

type Value struct {
	Type   byte
	Bulk   []byte
	Int    int64
	Array  []Value
	IsNull bool
}

func ReadValue(r *bufio.Reader) (Value, error) {
	remaining := MaxArrayLen

	return readValue(r, 1, &remaining)
}

func readValue(r *bufio.Reader, depth int, remaining *int64) (Value, error) {

	*remaining--

	if *remaining < 0 {
		return Value{}, errors.New("Total element size too large")
	}

	var value Value

	first, err := r.ReadByte()
	if err != nil {
		return Value{}, err
	}

	switch first {
	case Array:
		value, err := getArrayRESP(r, depth, remaining)
		if err != nil {
			return Value{}, err
		}

		return value, nil
	case BulkString:
		value.Type = BulkString
		value.IsNull = true
		line, err := readLine(r)
		if err != nil {
			return Value{}, err
		}

		pInt, err := strconv.ParseInt(string(line), 10, 64)
		if err != nil {
			return Value{}, err
		}

		value.Int = pInt

		if pInt == -1 {
			return value, nil
		}
		value.IsNull = false
		if pInt < -1 {
			return Value{}, errors.New("invalid resp line")
		}

		if value.Int > MaxBulkSize-2 {
			return Value{}, errors.New("Bulk size too large")
		}

		line, err = readNbytes(r, value.Int+2)
		if err != nil {
			return Value{}, err
		}

		if len(line) >= 2 && line[len(line)-2] == '\r' && line[len(line)-1] == '\n' {
			value.Bulk = line[:len(line)-2]
			return value, nil
		}

		return Value{}, errors.New("invalid resp line")

	case Error:
		value.Type = Error
		value.IsNull = false
		line, err := readLine(r)
		if err != nil {
			return Value{}, err
		}
		if bytes.IndexByte(line, '\r') != -1 {
			return Value{}, errors.New("invalid resp line")
		}

		value.Bulk = bytes.Clone(line)

		return value, nil
	case Integer:
		value.Type = Integer
		value.IsNull = false
		line, err := readLine(r)
		if err != nil {
			return Value{}, err
		}

		pInt, err := strconv.ParseInt(string(line), 10, 64)
		if err != nil {
			return Value{}, err
		}
		value.Int = pInt

		return value, nil
	case SimpleString:
		value.Type = SimpleString
		value.IsNull = false
		line, err := readLine(r)
		if err != nil {
			return Value{}, err
		}
		if bytes.IndexByte(line, '\r') != -1 {
			return Value{}, errors.New("invalid resp line")
		}

		value.Bulk = bytes.Clone(line)

		return value, nil
	default:
		return Value{}, errors.New("invalid resp type")
	}
}

func readLine(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		full := bytes.Clone(line)

		for errors.Is(err, bufio.ErrBufferFull) {
			line, err = r.ReadSlice('\n')
			if err != nil {
				if errors.Is(err, bufio.ErrBufferFull) {
					full = append(full, line...)
					if int64(len(full)) > MaxBulkSize {
						return nil, errors.New("line too large")
					}
					continue
				}
				if errors.Is(err, io.EOF) {
					return nil, io.ErrUnexpectedEOF
				}
				return nil, err
			}

			full = append(full, line...)
			if int64(len(full)) > MaxBulkSize {
				return nil, errors.New("line too large")
			}
			break
		}

		line = full
	}
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}

	if len(line) >= 2 && line[len(line)-2] == '\r' {
		return line[:len(line)-2], nil
	}

	return nil, errors.New("invalid resp line")
}

func readNbytes(r *bufio.Reader, count int64) ([]byte, error) {
	if count < 0 || count > MaxBulkSize {
		return nil, errors.New("Bulk size too large")
	}

	if count <= 4096 {
		nextLine := make([]byte, count)

		cnt, err := io.ReadFull(r, nextLine)
		if errors.Is(err, io.EOF) {
			return nil, io.ErrUnexpectedEOF
		}
		if err != nil || int64(cnt) != count {
			return nil, err
		}

		return nextLine, nil
	}

	fullLine := make([]byte, 0, 4096)

	nextLine := make([]byte, 4096)

	toRead := count

	for toRead > 0 {
		n := min(toRead, int64(len(nextLine)))

		cnt, err := io.ReadFull(r, nextLine[:n])
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}

		fullLine = append(fullLine, nextLine[:n]...)

		toRead -= int64(cnt)

	}

	if toRead != 0 {
		return nil, errors.New("Bulk size not match to bytes count")
	}

	return fullLine, nil
}

const MaxNestDepth int = 8

func getArrayRESP(r *bufio.Reader, depth int, remaining *int64) (Value, error) {
	var value Value
	value.Type = Array
	value.IsNull = true

	if depth > MaxNestDepth {
		return Value{}, errors.New("Array NestDepth exceeded")
	}

	line, err := readLine(r)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return Value{}, io.ErrUnexpectedEOF
		}
		return Value{}, err
	}

	pInt, err := strconv.ParseInt(string(line), 10, 64)
	if err != nil {
		return Value{}, err
	}

	if pInt == -1 {
		return value, nil
	}
	value.IsNull = false
	if pInt < -1 {
		return Value{}, errors.New("invalid resp line")
	}
	value.Int = pInt

	if value.Int > MaxArrayLen {
		return Value{}, errors.New("Array too large")
	}

	initCap := min(value.Int, 16)

	value.Array = make([]Value, 0, initCap)

	var i int64 = 0
	for ; i < value.Int; i++ {
		value.Array = append(value.Array, Value{})
		value.Array[i], err = readValue(r, depth+1, remaining)
		if errors.Is(err, io.EOF) {
			return Value{}, io.ErrUnexpectedEOF
		}
		if err != nil {
			return Value{}, err
		}
	}

	return value, nil
}

var ErrInvalidCommand = errors.New("Err Invalid Command")

const MaxCommandBytes int64 = MaxBulkSize

func ReadCommand(r *bufio.Reader, dst [][]byte) ([][]byte, error) {

	var totalBytes int64

	first, err := r.ReadByte()
	if err != nil {
		return nil, err
	}

	if first != Array {
		if first == SimpleString || first == Error || first == BulkString || first == Integer {
			return nil, fmt.Errorf("%w: element is not '*'", ErrInvalidCommand)
		}
		return nil, errors.New("First element is not '*'")
	}

	line, err := readLine(r)

	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}

	pInt, err := strconv.ParseInt(string(line), 10, 64)
	if err != nil {
		return nil, err
	}

	if pInt == -1 {
		return nil, fmt.Errorf("%w: element is '*-1'", ErrInvalidCommand)
	}

	if pInt == 0 {
		return nil, fmt.Errorf("%w: element is '*0'", ErrInvalidCommand)
	}

	if pInt < -1 {
		return nil, errors.New("invalid resp line")
	}

	if pInt > MaxArrayLen {
		return nil, errors.New("Array too large")
	}

	args := dst[:0]

	var i int64 = 0
	for ; i < pInt; i++ {

		first, err := r.ReadByte()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}

		if first != BulkString {
			if first == SimpleString || first == Error || first == Array || first == Integer {
				return nil, fmt.Errorf("%w: element is not '$'", ErrInvalidCommand)
			}
			return nil, errors.New("First element is not '$'")
		}

		line, err := readLine(r)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}

		pInt, err := strconv.ParseInt(string(line), 10, 64)
		if err != nil {
			return nil, err
		}

		if pInt == -1 {
			return nil, fmt.Errorf("%w: element is '$-1'", ErrInvalidCommand)
		}

		if pInt < -1 {
			return nil, errors.New("invalid resp line")
		}

		if pInt > MaxBulkSize-2 {
			return nil, errors.New("Bulk size too large")
		}

		if pInt > MaxCommandBytes-totalBytes {
			return nil, errors.New("Total Bulk size too large")
		}

		totalBytes += pInt

		line, err = readNbytes(r, pInt+2)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}

		if len(line) >= 2 && line[len(line)-2] == '\r' && line[len(line)-1] == '\n' {
			args = append(args, line[:len(line)-2])
			continue
		}

		return nil, errors.New("invalid resp line")

	}

	return args, nil
}

//---Write

var crlf = []byte("\r\n")
var nullBulk = []byte("$-1\r\n")
var nullArray = []byte("*-1\r\n")

func WriteValue(w io.Writer, v Value) error {
	if bw, ok := w.(*bufio.Writer); ok {
		return WriteValueBufio(bw, v)
	}

	bw := bufio.NewWriter(w)
	if err := WriteValueBufio(bw, v); err != nil {
		return err
	}

	return bw.Flush()
}

func WriteValueBufio(w *bufio.Writer, v Value) error {
	var bufWriteArgs [32]byte

	switch v.Type {
	case Array:
		if v.IsNull {
			_, err := w.Write(nullArray)
			if err != nil {
				return err
			}

			return nil
		}

		b := bufWriteArgs[:0]

		b = append(b, '*')

		pInt := len(v.Array)

		b = strconv.AppendInt(b, int64(pInt), 10)

		b = append(b, crlf...)

		var err error

		for _, c := range b {
			err = w.WriteByte(c)
		}

		if err != nil {
			return err
		}

		var i int64 = 0
		len := int64(len(v.Array))
		for ; i < len; i++ {
			err := WriteValueBufio(w, v.Array[i])
			if err != nil {
				return err
			}
		}

		return nil
	case BulkString:
		if v.IsNull {
			_, err := w.Write(nullBulk)
			if err != nil {
				return err
			}

			return nil
		}

		b := bufWriteArgs[:0]

		b = append(b, '$')

		pInt := len(v.Bulk)

		b = strconv.AppendInt(b, int64(pInt), 10)

		b = append(b, crlf...)

		var err error

		for _, c := range b {
			err = w.WriteByte(c)
		}

		if err != nil {
			return err
		}

		_, err = w.Write(v.Bulk)
		if err != nil {
			return err
		}

		_, err = w.Write(crlf)
		if err != nil {
			return err
		}

		return nil
	case Error:
		if bytes.IndexByte(v.Bulk, '\r') != -1 {
			return errors.New("invalid resp line")
		}
		if bytes.IndexByte(v.Bulk, '\n') != -1 {
			return errors.New("invalid resp line")
		}

		err := w.WriteByte('-')
		if err != nil {
			return err
		}
		_, err = w.Write(v.Bulk)
		if err != nil {
			return err
		}
		_, err = w.Write(crlf)
		if err != nil {
			return err
		}

		return nil
	case Integer:
		b := bufWriteArgs[:0]

		b = append(b, ':')

		b = strconv.AppendInt(b, v.Int, 10)

		var err error

		for _, c := range b {
			err = w.WriteByte(c)
			if err != nil {
				return err
			}
		}

		_, err = w.Write(crlf)
		if err != nil {
			return err
		}

		return nil
	case SimpleString:
		if bytes.IndexByte(v.Bulk, '\r') != -1 {
			return errors.New("invalid resp line")
		}
		if bytes.IndexByte(v.Bulk, '\n') != -1 {
			return errors.New("invalid resp line")
		}
		err := w.WriteByte('+')
		if err != nil {
			return err
		}
		_, err = w.Write(v.Bulk)
		if err != nil {
			return err
		}
		_, err = w.Write(crlf)
		if err != nil {
			return err
		}

		return nil
	default:
		return errors.New("invalid resp type")
	}
}
