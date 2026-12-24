package nanocached

import (
	"sync"
	"testing"
	"time"
)

func ageNodeList(client *Client) {
	client.mu.Lock()
	client.lastFetch = time.Now().Add(-2 * nodeListStaleAfter)
	client.mu.Unlock()
}

func TestASilentFirstDiscoveryAddressDoesNotStallOperationsOnAStaleList(t *testing.T) {
	_, first := startCluster(t, 1)
	second := startMockDiscovery(t, first.nodes, 1)
	client, err := Connect(Config{Addresses: []Address{addr(first.address()), addr(second.address())}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	first.laterListDelay.Store(int64(20 * time.Second))
	ageNodeList(client)

	started := time.Now()
	var gets sync.WaitGroup
	for range 50 {
		gets.Go(func() {
			if _, _, err := client.Get("k"); err != nil {
				t.Error(err)
			}
		})
	}
	gets.Wait()
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("50 concurrent gets took %v", elapsed)
	}

	deadline := time.Now().Add(8 * time.Second)
	for second.lCount.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the refresh never moved on to the second address")
		}
		time.Sleep(5 * time.Millisecond)
	}
	waitFor(t, func() bool { client.mu.Lock(); defer client.mu.Unlock(); return client.staleRefresh == nil }, "the refresh to end")
	if asked := first.lCount.Load(); asked != 2 {
		t.Fatalf("the first address was asked %d times, want 2 (connect and one shared refresh)", asked)
	}

	ageNodeList(client)
	if _, _, err := client.Get("k"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return second.lCount.Load() == 2 }, "a refresh from the address that last answered")
	if asked := first.lCount.Load(); asked != 2 {
		t.Fatalf("the silent address was asked again (%d times)", asked)
	}
}

func TestAClearOnAStaleListReachesANodeThatJoinedSince(t *testing.T) {
	_, discovery := startCluster(t, 1)
	client, err := Connect(Config{Addresses: []Address{addr(discovery.address())}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	joined := startMockNode(t, nil)
	joined.store.Store(storeKey{"", "k"}, []byte("v"))
	discovery.setNodes(append(append([]discoveredNode(nil), discovery.nodes...),
		discoveredNode{Name: "joined", Address: joined.address()}))
	discovery.laterListDelay.Store(int64(200 * time.Millisecond))
	ageNodeList(client)

	if err := client.ClearAll(); err != nil {
		t.Fatal(err)
	}

	joined.store.Range(func(key, _ any) bool {
		t.Fatalf("%v survived ClearAll on the node that joined", key)
		return false
	})
}

func TestAWriteOnAStaleListReachesTheOwnerThatReplacedADeadReplica(t *testing.T) {
	key := "k"
	owners := ownersOf(key)
	nodes, discovery := startCluster(t, 2)
	client, err := Connect(Config{Addresses: []Address{addr(discovery.address())}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	replacement := startMockNode(t, nil)
	nodes[owners[1]].close()
	discovery.setNodes([]discoveredNode{
		{Name: owners[0], Address: nodes[owners[0]].address()},
		{Name: "replacement", Address: replacement.address()},
	})
	discovery.laterListDelay.Store(int64(300 * time.Millisecond))
	ageNodeList(client)

	if err := client.Set(key, "v", 0); err != nil {
		t.Fatal(err)
	}

	if value, ok := replacement.store.Load(storeKey{"", key}); !ok || string(value.([]byte)) != "v" {
		t.Fatalf("the replacement owner holds %v (%v)", value, ok)
	}
}

func TestAPutIfAbsentOnAStaleListGoesToTheCurrentPrimary(t *testing.T) {
	old, current := startMockNode(t, nil), startMockNode(t, nil)
	discovery := startMockDiscovery(t, []discoveredNode{{Name: "old", Address: old.address()}}, 1)
	client, err := Connect(Config{Addresses: []Address{addr(discovery.address())}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	discovery.setNodes([]discoveredNode{{Name: "current", Address: current.address()}})
	discovery.laterListDelay.Store(int64(200 * time.Millisecond))
	ageNodeList(client)

	if stored, err := client.PutIfAbsent("k", []byte("v"), 0); err != nil || !stored {
		t.Fatalf("PutIfAbsent = %v, %v", stored, err)
	}

	if _, ok := old.store.Load(storeKey{"", "k"}); ok {
		t.Fatal("the write went to the node that left")
	}
	if _, ok := current.store.Load(storeKey{"", "k"}); !ok {
		t.Fatal("the write never reached the current primary")
	}
}
