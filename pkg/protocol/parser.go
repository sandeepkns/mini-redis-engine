// pkg/protocol/parser.go
package protocol

import (
	"bufio"
	"errors"
	"io"
	"strconv"
)

// ParseCommand reads from a network stream and deserializes a RESP Array command
func ParseCommand(reader *bufio.Reader) ([]string, error) {
	// 1. Read the first byte to determine the RESP type indicator
	lineType, err := reader.ReadByte()
	if err != nil {
		return nil, err
	}

	// For Redis commands, the incoming payload must wrap inside a RESP Array (*)
	if lineType != '*' {
		// If it's a simple inline text command (like our mock PING), handle gracefully
		inlineLine, _, err := reader.ReadLine()
		if err != nil {
			return nil, err
		}
		return []string{string(append([]byte{lineType}, inlineLine...))}, nil
	}

	// 2. Read the line up to \r\n to find out the number of array elements
	arrayLengthStr, err := readUntilCRLF(reader)
	if err != nil {
		return nil, err
	}

	arrayLength, err := strconv.Atoi(arrayLengthStr)
	if err != nil || arrayLength <= 0 {
		return nil, errors.New("invalid array length specifier")
	}

	// 3. Loop through and parse each item inside the array
	commandArgs := make([]string, 0, arrayLength)
	for i := 0; i < arrayLength; i++ {
		argType, err := reader.ReadByte()
		if err != nil {
			return nil, err
		}

		// Each element inside a command array must be a Bulk String ($)
		if argType != '$' {
			return nil, errors.New("expected bulk string specifier '$' inside array")
		}

		// Read the length of this specific string fragment
		strLenStr, err := readUntilCRLF(reader)
		if err != nil {
			return nil, err
		}

		strLen, err := strconv.Atoi(strLenStr)
		if err != nil || strLen < 0 {
			return nil, errors.New("invalid bulk string length")
		}

		// Read exactly strLen bytes from the buffer
		buf := make([]byte, strLen)
		_, err = io.ReadFull(reader, buf)
		if err != nil {
			return nil, err
		}

		// Consume the trailing \r\n after the bulk string data bytes
		_, err = reader.Discard(2)
		if err != nil {
			return nil, err
		}

		commandArgs = append(commandArgs, string(buf))
	}

	return commandArgs, nil
}

// readUntilCRLF is a helper function to read bytes until it encounters \r\n, returning the string without \r\n
func readUntilCRLF(reader *bufio.Reader) (string, error) {
	line, _, err := reader.ReadLine() // ReadLine automatically drops trailing \r\n delimiters
	if err != nil {
		return "", err
	}
	return string(line), nil
}
