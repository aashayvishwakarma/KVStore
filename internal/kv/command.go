package kv

import (
  "encoding/json"
)

type Op string

const (
  OpPut Op = "put"
)

type Command struct {
  Op    Op     `json:"op"`
  Key   string `json:"key"`
  Value string `json:"value,omitempty"`
}

func Encode(cmd Command) ([]byte, error) {
  return json.Marshal(cmd)
}

func Decode(b []byte) (Command, error) {
  var c Command
  err := json.Unmarshal(b, &c)
  return c, err
}
