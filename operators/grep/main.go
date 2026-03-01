package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"
)

// grep: prints the line if it contains the pattern; otherwise prints "line\t"
// so downstream receives an ack with empty value.
func main() {
	pattern := ""
	if len(os.Args) > 1 {
		pattern = os.Args[1]
	}

	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		line := sc.Text()
		if pattern == "" || strings.Contains(line, pattern) {
			fmt.Println(line)
		} else {
			fmt.Printf("%s\t\n", line)
		}
	}
}
