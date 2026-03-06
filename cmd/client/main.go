package main

import (
  "context"
  "flag"
  "fmt"
  "log"
  "os"
  "time"

  "google.golang.org/grpc"
  "google.golang.org/grpc/credentials/insecure"

  kvpb "raftkv/gen/kvpb"
)

func main() {
  target := flag.String("target", "localhost:9001", "node address host:port")
  timeout := flag.Duration("timeout", 2*time.Second, "request timeout")
  flag.Parse()

  if flag.NArg() < 2 {
    fmt.Println("usage:")
    fmt.Println("  client --target host:port get <key>")
    fmt.Println("  client --target host:port put <key> <value>")
    os.Exit(2)
  }

  cmd := flag.Arg(0)

  conn, err := grpc.Dial(*target, grpc.WithTransportCredentials(insecure.NewCredentials()))
  if err != nil { log.Fatalf("dial: %v", err) }
  defer conn.Close()

  c := kvpb.NewKVClient(conn)

  ctx, cancel := context.WithTimeout(context.Background(), *timeout)
  defer cancel()

  switch cmd {
  case "get":
    key := flag.Arg(1)
    resp, err := c.Get(ctx, &kvpb.GetRequest{Key: key})
    if err != nil { log.Fatalf("get: %v", err) }
    if resp.LeaderHint != "" {
      fmt.Printf("NOT_LEADER leader_hint=%s\n", resp.LeaderHint)
      return
    }
    if !resp.Found {
      fmt.Println("(not found)")
      return
    }
    fmt.Println(resp.Value)

  case "put":
    if flag.NArg() < 3 { log.Fatalf("put requires <key> <value>") }
    key, value := flag.Arg(1), flag.Arg(2)
    resp, err := c.Put(ctx, &kvpb.PutRequest{Key: key, Value: value})
    if err != nil { log.Fatalf("put: %v", err) }
    if resp.LeaderHint != "" {
      fmt.Printf("NOT_LEADER leader_hint=%s\n", resp.LeaderHint)
      return
    }
    fmt.Println("ok")

  default:
    log.Fatalf("unknown command: %s", cmd)
  }
}
