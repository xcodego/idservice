package main

import (
	"go.uber.org/zap"

	"idservice/server"
)

func main() {
	defer func() {
		_ = server.Logger.Sync()
	}()

	cfg, err := server.LoadConfig()
	if err != nil {
		server.Logger.Fatal("load config failed", zap.Error(err))
	}
	if err := server.Run(cfg); err != nil {
		server.Logger.Fatal("idservice exited with error", zap.Error(err))
	}
}
