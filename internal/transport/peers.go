// transport/peers.go — thin re-export for backwards compat during migration.
// All logic lives in internal/peers.
package transport

import "raftkv/internal/peers"

// PeerClients is an alias so existing transport code compiles unchanged.
type PeerClients = peers.PeerClients

func NewPeerClients(selfID string, p map[string]string) *PeerClients {
	return peers.NewPeerClients(selfID, p)
}
