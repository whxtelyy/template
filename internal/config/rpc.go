package config

import "fmt"

type RPCConfig struct{ GRPCAddr, PushGRPCAddr, PushTransport string }

func loadRPC() (cfg RPCConfig, err error) {
	for name, dst := range map[string]*string{"GRPC_ADDR": &cfg.GRPCAddr, "PUSH_GRPC_ADDR": &cfg.PushGRPCAddr, "PUSH_TRANSPORT": &cfg.PushTransport} {
		*dst, err = requiredString(name)
		if err != nil {
			return cfg, err
		}
	}
	if cfg.PushTransport != "grpc" && cfg.PushTransport != "http" {
		return cfg, fmt.Errorf("PUSH_TRANSPORT must be grpc or http")
	}
	return cfg, nil
}
