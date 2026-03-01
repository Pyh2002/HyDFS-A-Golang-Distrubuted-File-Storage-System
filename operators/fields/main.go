package main

import (
	"bufio"
	"encoding/csv"
	"os"
	"strings"
)

// fields_1_3: emits CSV columns 1-3 for each input line.
// The CSV parser respects quoted commas, so the first two numeric
// columns (e.g., "677,227") remain a single field.
func main() {
	sc := bufio.NewScanner(os.Stdin)
	// Allow moderately long lines to pass through.
	sc.Buffer(make([]byte, 0, 1024*1024), 1024*1024)

	w := csv.NewWriter(os.Stdout)

	for sc.Scan() {
		line := sc.Text()
		r := csv.NewReader(strings.NewReader(line))
		r.FieldsPerRecord = -1

		fields, err := r.Read()
		if err != nil {
			// Skip malformed lines.
			continue
		}

		upper := 3
		if len(fields) < upper {
			upper = len(fields)
		}
		if upper == 0 {
			continue
		}

		// Write the first up-to-three fields as CSV to preserve quoting.
		if err := w.Write(fields[:upper]); err != nil {
			continue
		}
		// Flush per record so downstream readers receive output promptly.
		w.Flush()
	}

	w.Flush()
}
