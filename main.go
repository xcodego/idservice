package main

import (
	"log"

	"idservice/server"
)

func main() {
	cfg, err := server.LoadConfig()
	if err != nil {
		log.Fatalf("load config failed: %v", err)
	}
	if err := server.Run(cfg); err != nil {
		log.Fatalf("idservice exited with error: %v", err)
	}
}
