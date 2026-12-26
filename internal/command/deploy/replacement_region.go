package deploy

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	fly "github.com/superfly/fly-go"
	"github.com/superfly/flyctl/internal/command/deploycontext"
	"github.com/superfly/flyctl/internal/flyerr"
	"github.com/superfly/flyctl/internal/requestauth"
)

type retainedMachine struct {
	region string
	verify bool
}

type regionalPeers map[string]retainedMachine

func (peers regionalPeers) record(m *fly.Machine) {
	if persistentMachine(m) {
		peers[m.ID] = retainedMachine{region: m.Region}
	}
}

func (peers regionalPeers) recordUnleased(m *fly.Machine) {
	if persistentMachine(m) {
		peers[m.ID] = retainedMachine{region: m.Region, verify: true}
	}
}

func (peers regionalPeers) hasPeer(target, region string) bool {
	for id, peer := range peers {
		if id != target && !peer.verify && peer.region == region {
			return true
		}
	}

	return false
}

func (md *machineDeployment) retainMachineRegion(m *fly.Machine) {
	if md.retainedMachines == nil {
		md.retainedMachines = make(regionalPeers)
	}
	md.retainedMachines.record(m)
}

// Only the Machines excluded from updates and successful group launches
// qualify. Reconcile those IDs before each batch, including recovery.
func (md *machineDeployment) refreshRetainedMachines(live map[string]*fly.Machine) {
	for id, peer := range md.retainedMachines {
		if m := live[id]; m != nil {
			md.retainedMachines[id] = retainedMachine{}
			md.retainedMachines.recordUnleased(m)
		} else {
			peer.verify = true
			md.retainedMachines[id] = peer
		}
	}
}

// Bound all peer reads together. An unleased Machine may have disappeared
// even if it was present in the list at the beginning of the batch.
func (md *machineDeployment) confirmPeer(ctx context.Context, peers regionalPeers, target, region string) bool {
	scoped := requestauth.WithOrganizations(ctx, uint64(md.app.Organization.InternalNumericID))
	lookup, cancel := context.WithTimeout(fly.WithoutHTTPRetries(scoped), 2*time.Second)
	defer cancel()

	return peers.confirm(lookup, md, target, region) || md.retainedMachines.confirm(lookup, md, target, region)
}

func (peers regionalPeers) confirm(ctx context.Context, md *machineDeployment, target, region string) bool {
	for id, peer := range peers {
		if id == target || !peer.verify || peer.region != region {
			continue
		}
		if ctx.Err() != nil {
			return false
		}
		m, err := md.flapsClient.Get(ctx, md.app.Name, id)
		if err != nil || ctx.Err() != nil || !persistentMachine(m) || m.ID != id {
			continue
		}
		if m.Region == region {
			return true
		}
	}

	return false
}

func canCreateFirst(current, desired *fly.MachineConfig) bool {
	return len(current.Mounts) == 0 && len(desired.Mounts) == 0 && desired.Spot == nil
}

// Only a serial worker can rely on the leases of its pending updates.
// The batch shares completed results across workers.
type serialPeersKey struct{}

func withSerialPeers(ctx context.Context, entries []*machineUpdateEntry) context.Context {
	if len(entries) < 2 {
		return ctx
	}
	peers := make(regionalPeers)
	for _, e := range entries {
		if e.leasableMachine.HasLease() {
			peers.record(e.leasableMachine.Machine())
		}
	}

	return context.WithValue(ctx, serialPeersKey{}, peers)
}

func serialPeers(ctx context.Context) regionalPeers {
	peers, _ := ctx.Value(serialPeersKey{}).(regionalPeers)

	return peers
}

// Workers share inventory lookups within one attempt. After they join, a
// fresh batch can retry interrupted reads and refresh volume inventory.
type replacementBatch struct {
	regions, volumes         sync.Once
	regionCause, volumeCause error
	volumeErr                error
	mu                       sync.Mutex
	peers                    regionalPeers
}

func (md *machineDeployment) beginReplacementBatch(live map[string]*fly.Machine) {
	md.refreshRetainedMachines(live)
	md.inventoryRegions = nil
	md.volumeRegions = nil
	md.replacements = replacementBatch{peers: make(regionalPeers)}
}

// The caller holds a lease. Even if an update fails, this Machine stays
// until its replacement exists. Never count another destroy-first plan.
func (md *machineDeployment) recordCreateFirst(m *fly.Machine, desired *fly.MachineConfig) {
	if persistentMachine(m) && m.Region != "" && desired != nil && !desired.AutoDestroy && canCreateFirst(m.Config, desired) {
		md.replacements.peers[m.ID] = retainedMachine{region: m.Region}
	}
}

// Switch identities before DELETE, including when its response is lost.
// The replacement can lose its lease before a sibling checks it.
func (b *replacementBatch) cutover(originalID string, next *fly.Machine) {
	b.mu.Lock()
	defer b.mu.Unlock()
	// A mounted original isn't a peer until the detach fallback has
	// actually staged a replacement. Always publish the new identity.
	if b.peers == nil {
		b.peers = make(regionalPeers)
	}
	delete(b.peers, originalID)
	b.peers.recordUnleased(next)
}

// A successful in-place update keeps its lease through the batch. A new
// Machine can lose its lease before another worker needs it.
func (b *replacementBatch) completed(ctx context.Context, previous, current *fly.Machine, leased bool) {
	if previous != nil {
		delete(serialPeers(ctx), previous.ID)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.peers == nil {
		return
	}
	if previous != nil {
		delete(b.peers, previous.ID)
	}
	if leased && previous != nil && current != nil && previous.ID == current.ID {
		b.peers.record(current)
	} else {
		b.peers.recordUnleased(current)
	}
}

// Never hold the lock across an API call.
func (b *replacementBatch) snapshot(serial regionalPeers) regionalPeers {
	b.mu.Lock()
	peers := maps.Clone(b.peers)
	b.mu.Unlock()
	if len(peers) == 0 {
		return serial
	}
	maps.Copy(peers, serial)

	return peers
}

func (md *machineDeployment) checkReplacementRegion(ctx context.Context, id, region string) error {
	if md.restartOnly || ctx.Value(deploycontext.IsFirstLaunchKey) == true || region == "" {
		return ctx.Err()
	}
	peers := md.replacements.snapshot(serialPeers(ctx))
	if peers.hasPeer(id, region) || md.retainedMachines.hasPeer(id, region) {
		return ctx.Err()
	}
	deprecated, err := md.checkRegion(ctx, region, true)
	if ctx.Err() != nil || (err == nil && !deprecated) {
		return ctx.Err()
	}
	// A parallel update may have completed during the inventory reads.
	peers = md.replacements.snapshot(serialPeers(ctx))
	if peers.hasPeer(id, region) || md.confirmPeer(ctx, peers, id, region) || ctx.Err() != nil {
		return ctx.Err()
	}
	// Both Once calls completed. Another group can cancel a shared lookup
	// and finish after us. Preserve its error so recovery makes the same
	// retry decision whichever group finishes first.
	if cause := errors.Join(md.replacements.regionCause, md.replacements.volumeCause); cause != nil {
		return fmt.Errorf("could not verify whether region %s accepts new Machines: %w", region, cause)
	}
	if lookupErr := md.replacements.volumeErr; lookupErr != nil {
		err := fmt.Errorf("could not verify volumes in region %s before replacing Machine %s: %w", region, id, lookupErr)
		return &unrecoverableError{err: flyerr.WithSuggestion(err, replacementRegionAdvice)}
	}
	if err != nil {
		return &unrecoverableError{err: err}
	}
	err = fmt.Errorf("replacing Machine %s would destroy it before creating its replacement in deprecated region %s", id, region)
	const oneAtATime = "If several Machines need replacement, wait for other deploys to finish and deploy one at a time with `--only-machines ID --process-groups GROUP`. "

	return &unrecoverableError{err: flyerr.Expected(flyerr.WithSuggestion(err, oneAtATime+replacementRegionAdvice))}
}
