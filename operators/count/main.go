package main

import (
	"bufio"
	"fmt"
	"os"
)

// count: emits "<line>\t1" for each input line.
func main() {
	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		line := sc.Text()
		fmt.Printf("%s\t1\n", line)
	}
}
