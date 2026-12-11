package main

import (
	"fmt"
	"os"
)

func main() {
	root, sock := os.Getenv("SEED_TREE"), os.Getenv("SCANNER_SOCKET")
	if root == "" || sock == "" {
		fmt.Fprintln(os.Stderr, "SEED_TREE and SCANNER_SOCKET must be set")
		os.Exit(2)
	}
	fmt.Fprintln(os.Stderr, "detector: skeleton (Phase 0); tree=", root, "socket=", sock)
	select {}
}
