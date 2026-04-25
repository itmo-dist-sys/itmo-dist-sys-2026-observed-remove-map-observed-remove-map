package node

import (
	"context"
	"fmt"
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

// CRDTMapNode is a state-based OR-Map with LWW values.
type CRDTMapNode struct {
	*hive.BaseNode
	mapState   MapState
	allNodeIDs []string
	counter    uint64
}

// NewCRDTMapNode creates a CRDT map node for the provided peer set.
func NewCRDTMapNode(id string, allNodeIDs []string) *CRDTMapNode {
	return &CRDTMapNode{
		BaseNode:   hive.NewBaseNode(id),
		mapState:   make(MapState),
		allNodeIDs: allNodeIDs,
		counter:    0,
	}
}

// Start starts message processing and anti-entropy broadcast (flood/gossip).
func (n *CRDTMapNode) Start(ctx context.Context) error {
	n.BaseNode.Start(ctx)

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(1 * time.Second):
				for _, id := range n.allNodeIDs {
					if id == n.ID() {
						continue
					}
					n.Send(id, n.mapState)
				}
			}
		}
	}()

	return nil
}

// Put writes a value with a fresh local version.
func (n *CRDTMapNode) Put(k, v string) {
	n.counter++
	n.mapState[k] = StateEntry{
		Value:     v,
		Tombstone: false,
		Version: Version{
			Counter: n.counter,
			NodeID:  n.ID(),
		},
	}
}

// Get returns the current visible value for key k.
func (n *CRDTMapNode) Get(k string) (string, bool) {
	v, ok := n.mapState[k]
	if !ok {
		return "", false
	}
	if v.Tombstone {
		return "", false
	}
	return v.Value, true
}

// Delete marks the key as removed via a tombstone.
func (n *CRDTMapNode) Delete(k string) {
	n.counter++
	n.mapState[k] = StateEntry{
		Value:     "",
		Tombstone: true,
		Version: Version{
			Counter: n.counter,
			NodeID:  n.ID(),
		},
	}
}

// Merge joins local state with a remote state snapshot.
func (n *CRDTMapNode) Merge(remote MapState) {
	for k := range remote {
		if remote[k].Version.Counter > n.mapState[k].Version.Counter {
			n.mapState[k] = remote[k]
		} else if remote[k].Version.Counter == n.mapState[k].Version.Counter && remote[k].Version.NodeID > n.mapState[k].Version.NodeID {
			n.mapState[k] = remote[k]
		}
	}
}

// State returns a copy of the full CRDT state.
func (n *CRDTMapNode) State() MapState {
	return maps.Clone(n.mapState)
}

// ToMap returns a value-only map view without tombstones.
func (n *CRDTMapNode) ToMap() map[string]string {
	result := make(map[string]string)
	for k, v := range n.mapState {
		if v.Tombstone {
			continue
		}
		result[k] = v.Value
	}

	return result
}

// Receive applies remote state snapshots.
func (n *CRDTMapNode) Receive(msg *hive.Message) error {
	mapState, ok := msg.Payload.(MapState)
	if !ok {
		return fmt.Errorf("invalid payload type: %T", msg.Payload)
	}
	n.Merge(mapState)

	return nil
}
