package nexus

import (
	"sync"

	persistencespb "go.temporal.io/server/api/persistence/v1"
)

type EndpointLookupCache struct {
	ownerActive          bool
	lock                 sync.RWMutex
	tableVersion         int64
	nexusEndpointsByID   map[string]*persistencespb.NexusEndpointEntry // Mapping of endpoint ID -> endpoint.
	nexusEndpointsByName map[string]*persistencespb.NexusEndpointEntry // Mapping of endpoint name -> endpoint.
}

func NewEndpointLookupCache() *EndpointLookupCache {
	return &EndpointLookupCache{
		nexusEndpointsByID:   make(map[string]*persistencespb.NexusEndpointEntry),
		nexusEndpointsByName: make(map[string]*persistencespb.NexusEndpointEntry),
	}
}

func (c *EndpointLookupCache) SetOwnerActive(active bool) {
	c.lock.Lock()
	defer c.lock.Unlock()
	c.ownerActive = active
}

func (c *EndpointLookupCache) GetByID(id string) (*persistencespb.NexusEndpointEntry, int64, bool) {
	c.lock.RLock()
	defer c.lock.RUnlock()
	entry, ok := c.nexusEndpointsByID[id]
	return entry, c.tableVersion, ok
}

func (c *EndpointLookupCache) GetByName(name string) (*persistencespb.NexusEndpointEntry, int64, bool) {
	c.lock.RLock()
	defer c.lock.RUnlock()
	entry, ok := c.nexusEndpointsByName[name]
	return entry, c.tableVersion, ok
}

func (c *EndpointLookupCache) TableVersion() int64 {
	c.lock.RLock()
	defer c.lock.RUnlock()
	return c.tableVersion
}

func (c *EndpointLookupCache) Reset() {
	c.lock.Lock()
	defer c.lock.Unlock()
	if c.ownerActive {
		return
	}
	c.tableVersion = 0
	c.nexusEndpointsByID = make(map[string]*persistencespb.NexusEndpointEntry)
	c.nexusEndpointsByName = make(map[string]*persistencespb.NexusEndpointEntry)
}

func (c *EndpointLookupCache) ResetOwner() {
	c.lock.Lock()
	defer c.lock.Unlock()
	c.tableVersion = 0
	c.nexusEndpointsByID = make(map[string]*persistencespb.NexusEndpointEntry)
	c.nexusEndpointsByName = make(map[string]*persistencespb.NexusEndpointEntry)
}

func (c *EndpointLookupCache) Apply(
	tableVersion int64,
	previous *persistencespb.NexusEndpointEntry,
	current *persistencespb.NexusEndpointEntry,
) {
	c.lock.Lock()
	defer c.lock.Unlock()
	c.applyLocked(tableVersion, previous, current)
}

func (c *EndpointLookupCache) applyLocked(
	tableVersion int64,
	previous *persistencespb.NexusEndpointEntry,
	current *persistencespb.NexusEndpointEntry,
) {
	if tableVersion < c.tableVersion {
		return
	}

	c.tableVersion = tableVersion
	if previous != nil {
		delete(c.nexusEndpointsByID, previous.Id)
		delete(c.nexusEndpointsByName, previous.Endpoint.Spec.Name)
	}
	if current != nil {
		c.nexusEndpointsByID[current.Id] = current
		c.nexusEndpointsByName[current.Endpoint.Spec.Name] = current
	}
}

func (c *EndpointLookupCache) ReplaceAll(tableVersion int64, entries []*persistencespb.NexusEndpointEntry) {
	c.replaceAll(tableVersion, entries, false)
}

func (c *EndpointLookupCache) ReplaceAllOwner(tableVersion int64, entries []*persistencespb.NexusEndpointEntry) {
	c.replaceAll(tableVersion, entries, true)
}

func (c *EndpointLookupCache) replaceAll(tableVersion int64, entries []*persistencespb.NexusEndpointEntry, owner bool) {
	nexusEndpointsByID := make(map[string]*persistencespb.NexusEndpointEntry, len(entries))
	nexusEndpointsByName := make(map[string]*persistencespb.NexusEndpointEntry, len(entries))
	for _, entry := range entries {
		nexusEndpointsByID[entry.Id] = entry
		nexusEndpointsByName[entry.Endpoint.Spec.Name] = entry
	}

	c.lock.Lock()
	defer c.lock.Unlock()
	if c.ownerActive && !owner {
		return
	}
	if tableVersion < c.tableVersion {
		return
	}
	c.tableVersion = tableVersion
	c.nexusEndpointsByID = nexusEndpointsByID
	c.nexusEndpointsByName = nexusEndpointsByName
}
