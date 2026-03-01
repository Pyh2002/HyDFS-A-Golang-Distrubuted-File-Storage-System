package main

import (
	"bufio"
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
)

// aggregate_by_key: expects 1 arg (1-based column index).
// Emits "<key>\t1" for each line to drive downstream aggregation.
func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: aggregate_by_key <column_index>")
		os.Exit(1)
	}
	colIdx, err := strconv.Atoi(os.Args[1])
	if err != nil || colIdx < 1 {
		fmt.Fprintln(os.Stderr, "column_index must be >= 1")
		os.Exit(1)
	}

	reader := bufio.NewReader(os.Stdin)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			if err == io.EOF {
				break
			}
			// skip on read errors
			continue
		}
		key := ""
		line = strings.TrimRight(line, "\r\n")
		if line != "" {
			r := csv.NewReader(strings.NewReader(line))
			r.FieldsPerRecord = -1
			fields, err := r.Read()
			if err == nil && colIdx <= len(fields) {
				key = fields[colIdx-1]
			}
		}
		// Write immediately so downstream readers aren't blocked.
		fmt.Printf("%s\t1\n", key)
	}
}
