package main

import (
  "flag"
  "log"
  "net"
  "os"
  "os/signal"
  "strings"
  "syscall"

  "google.golang.org/grpc"

  "raftkv/internal/node"
)

func main() {
  var (
    id   = flag.String("id", "1", "node id")
    addr = flag.String("addr", "0.0.0.0:9001", "listen address")
    peersStr = flag.String("peers", "", "peer map: 1=host:port,2=host:port,...")
    dataDir  = flag.String("data", "./data", "data directory for WAL/snapshots")
  )
  flag.Parse()

  peers := map[string]string{}
  if *peersStr != "" {
    parts := strings.Split(*peersStr, ",")
    for _, p := range parts {
      kv := strings.SplitN(p, "=", 2)
      if len(kv) == 2 {
        peers[kv[0]] = kv[1]
      }
    }
  }

  if err := os.MkdirAll(*dataDir, 0o755); err != nil {
    log.Fatalf("mkdir data: %v", err)
  }

  lis, err := net.Listen("tcp", *addr)
  if err != nil { log.Fatalf("listen: %v", err) }

  grpcServer := grpc.NewServer()

  n, err := node.New(node.Config{
    ID: *id,
    Addr: *addr,
    Peers: peers,
    DataDir: *dataDir,
  })
  if err != nil { log.Fatalf("node init: %v", err) }

  n.Register(grpcServer)

  go func() {
    log.Printf("[node %s] listening on %s", *id, *addr)
    if err := grpcServer.Serve(lis); err != nil {
      log.Fatalf("serve: %v", err)
    }
  }()

  // Graceful shutdown
  sigCh := make(chan os.Signal, 1)
  signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
  <-sigCh
  log.Printf("[node %s] shutting down", *id)
  n.Close()
  grpcServer.GracefulStop()
}
