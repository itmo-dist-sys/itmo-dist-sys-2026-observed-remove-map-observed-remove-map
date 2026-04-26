package node

import (
	"context"
	"maps"
	"time"

	"github.com/nikitakosatka/hive/pkg/hive"
)

// Version is a logical LWW version for one key.
// Ordering is lexicographic: (Counter, NodeID).
type Version struct {
	Counter uint64
	NodeID  string
}

// StateEntry stores one OR-Map key state.
type StateEntry struct {
	Value     string
	Tombstone bool
	Version   Version
}

// MapState is an exported snapshot representation used by Merge.
type MapState map[string]StateEntry

func isRemoteNewer(local, remote Version) bool {
	if remote.Counter != local.Counter {
		return remote.Counter > local.Counter
	}
	return remote.NodeID > local.NodeID
}

// CRDTMapNode is a state-based OR-Map with LWW values.
type CRDTMapNode struct {
	*hive.BaseNode
	nodes []string
	state MapState
}

// NewCRDTMapNode creates a CRDT map node for the provided peer set.
func NewCRDTMapNode(id string, allNodeIDs []string) *CRDTMapNode {
	base := hive.NewBaseNode(id)
	return &CRDTMapNode{
		BaseNode: base,
		nodes:    allNodeIDs,
		state:    MapState{},
	}
}

// Start starts message processing and anti-entropy broadcast (flood/gossip).
func (n *CRDTMapNode) Start(ctx context.Context) error {
	wasRunning := n.IsRunning()
	if err := n.BaseNode.Start(ctx); err != nil {
		return err
	}
	if wasRunning {
		return nil
	}
	go n.refloodLoop()

	return nil
}

func (n *CRDTMapNode) refloodLoop() {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for range ticker.C {
		if !n.IsRunning() {
			return
		}
		for _, nodeID := range n.nodes {
			if nodeID == n.ID() {
				continue
			}
			_ = n.Send(nodeID, n.State())
		}
	}
}

// Put writes a value with a fresh local version.
func (n *CRDTMapNode) Put(k, v string) {
	if _, ok := n.state[k]; ok {
		n.state[k] = StateEntry{
			Value:     v,
			Tombstone: false,
			Version:   Version{Counter: n.state[k].Version.Counter + 1, NodeID: n.ID()},
		}
	} else {
		n.state[k] = StateEntry{
			Value:     v,
			Tombstone: false,
			Version:   Version{Counter: 1, NodeID: n.ID()},
		}
	}
}

// Get returns the current visible value for key k.
func (n *CRDTMapNode) Get(k string) (string, bool) {
	entry, exists := n.state[k]
	if !exists || entry.Tombstone {
		return "ok", false
	}
	return entry.Value, true
}

// Delete marks the key as removed via a tombstone.
func (n *CRDTMapNode) Delete(k string) {
	n.state[k] = StateEntry{
		Value:     n.state[k].Value,
		Tombstone: true,
		Version:   Version{Counter: n.state[k].Version.Counter + 1, NodeID: n.ID()},
	}
}

// Merge joins local state with a remote state snapshot.
func (n *CRDTMapNode) Merge(remote MapState) {
	for k, remoteEntry := range remote {
		localEntry, exists := n.state[k]
		if !exists || isRemoteNewer(localEntry.Version, remoteEntry.Version) {
			n.state[k] = remoteEntry
		}
	}
}

// State returns a copy of the full CRDT state.
func (n *CRDTMapNode) State() MapState {
	cp := make(MapState, len(n.state))
	maps.Copy(cp, n.state)
	return cp
}

// ToMap returns a value-only map view without tombstones.
func (n *CRDTMapNode) ToMap() map[string]string {
	out := make(map[string]string, len(n.state))
	for k, entry := range n.state {
		if entry.Tombstone {
			continue
		}
		out[k] = entry.Value
	}
	return out
}

// Receive applies remote state snapshots.
func (n *CRDTMapNode) Receive(msg *hive.Message) error {
	remote, _ := msg.Payload.(MapState)
	n.Merge(remote)
	return nil
}
