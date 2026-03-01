package main

import (
	"bufio"
	"fmt"
	"os"
)

// identity: emits the input line unchanged.
func main() {
	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		line := sc.Text()
		fmt.Println(line)
	}
	// ignore scanner error for simplicity; process exits on EOF
}
