package nanocached

import (
	"fmt"
	"testing"
	"time"
)

// ── Issue #2308: a replica's `W` sends the write to the added owner ──

const addedName = "a9e1c3d5-2f4b-4a6c-8e0d-1b3c5d7e9f20"

// swapInAdded starts a third node and makes discovery list it in place of
// replaced. The client keeps routing by the two-node list until it
// refreshes.
func swapInAdded(t *testing.T, discovery *mockDiscovery, nodes map[string]*mockNode, replaced string) *mockNode {
	t.Helper()
	added := startMockNode(t, nil)
	var roster []discoveredNode
	for _, name := range testNames {
		if name != replaced {
			roster = append(roster, discoveredNode{Name: name, Address: nodes[name].address()})
		}
	}
	roster = append(roster, discoveredNode{Name: addedName, Address: added.address()})
	discovery.setNodes(roster)
	return added
}

// keysWithPrimaryZero returns keys whose primary is testNames[0] under the
// two-node list, so the other node is a replica for every one of them.
func keysWithPrimaryZero(count int) []string {
	var keys []string
	for i := 0; len(keys) < count; i++ {
		key := fmt.Sprintf("k%d", i)
		if ownersOf(key)[0] == testNames[0] {
			keys = append(keys, key)
		}
	}
	return keys
}

func connectForFollowUp(t *testing.T, discovery *mockDiscovery, fireAndForget bool) *Client {
	t.Helper()
	client, err := Connect(Config{
		Addresses:             []Address{addr(discovery.address())},
		FireAndForgetReplicas: fireAndForget,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	// Past the minimum interval between forced refreshes, so the
	// follow-up's refresh is not folded into the bootstrap fetch.
	time.Sleep(250 * time.Millisecond)
	return client
}

func TestAReplicaRefusingASetSendsItToTheOwnerTheRefreshedListAdds(t *testing.T) {
	key := keysWithPrimaryZero(1)[0]
	nodes, discovery := startCluster(t, 2)
	client := connectForFollowUp(t, discovery, false)
	replica := nodes[testNames[1]]
	replica.setWrongNodeLeft.Store(1)
	added := swapInAdded(t, discovery, nodes, testNames[1])

	if err := client.Set(key, "v", 0); err != nil {
		t.Fatal(err)
	}
	// Before Set returned, not eventually.
	if !added.hasKey(key) {
		t.Fatal("the added owner never got the write")
	}
	if !nodes[testNames[0]].hasKey(key) || replica.hasKey(key) {
		t.Fatal("primary or replica holds the wrong thing")
	}
	if got := client.Stats().ReplicaWriteFailures; got != 1 {
		t.Fatalf("ReplicaWriteFailures = %d, want 1", got)
	}
}

func TestAReplicaRefusingASetSendsNothingMoreWhenTheListIsUnchanged(t *testing.T) {
	key := keysWithPrimaryZero(1)[0]
	nodes, discovery := startCluster(t, 2)
	client := connectForFollowUp(t, discovery, false)
	replica := nodes[testNames[1]]
	replica.setWrongNodeLeft.Store(2)
	fetches := discovery.lCount.Load()

	if err := client.Set(key, "v", 0); err != nil {
		t.Fatal(err)
	}
	if left := replica.setWrongNodeLeft.Load(); left != 1 {
		t.Fatalf("the refusing node was sent the write again (%d W left)", left)
	}
	if got := discovery.lCount.Load(); got != fetches+1 {
		t.Fatalf("node-list fetches = %d, want %d", got, fetches+1)
	}
}

func TestAReplicaRefusingAnIncrementsResultSendsItToTheAddedOwner(t *testing.T) {
	key := keysWithPrimaryZero(1)[0]
	nodes, discovery := startCluster(t, 2)
	client := connectForFollowUp(t, discovery, false)
	nodes[testNames[0]].store.Store(storeKey{"", key}, []byte("1"))
	nodes[testNames[1]].setWrongNodeLeft.Store(1)
	added := swapInAdded(t, discovery, nodes, testNames[1])

	value, ok, err := client.Incr(key, 1)
	if err != nil || !ok || value != 2 {
		t.Fatalf("Incr = %d, %v, %v", value, ok, err)
	}
	if got, _ := added.storedValue(key); got != "2" {
		t.Fatalf("added owner holds %q, want 2", got)
	}
}

func TestAReplicaRefusingADeleteOrAConditionalWriteSendsItToTheAddedOwner(t *testing.T) {
	for _, round := range []string{"delete", "putIfAbsent"} {
		t.Run(round, func(t *testing.T) {
			key := keysWithPrimaryZero(1)[0]
			nodes, discovery := startCluster(t, 2)
			client := connectForFollowUp(t, discovery, false)
			added := startMockNode(t, nil)
			if round == "delete" {
				for _, node := range []*mockNode{nodes[testNames[0]], nodes[testNames[1]], added} {
					node.store.Store(storeKey{"", key}, []byte("v"))
				}
			}
			nodes[testNames[1]].wrongNodeLeft.Store(1)
			discovery.setNodes([]discoveredNode{
				{Name: testNames[0], Address: nodes[testNames[0]].address()},
				{Name: addedName, Address: added.address()},
			})

			if round == "delete" {
				existed, err := client.Delete(key)
				if err != nil || !existed {
					t.Fatalf("Delete = %v, %v", existed, err)
				}
				if added.hasKey(key) {
					t.Fatal("the added owner still holds the key")
				}
			} else {
				stored, err := client.PutIfAbsent(key, []byte("v"), 0)
				if err != nil || !stored {
					t.Fatalf("PutIfAbsent = %v, %v", stored, err)
				}
				if !added.hasKey(key) {
					t.Fatal("the added owner never got the write")
				}
			}
		})
	}
}

func TestAReplicaRefusingABatchedSetSendsThoseKeysToTheAddedOwnerInBatchedFrames(t *testing.T) {
	keys := keysWithPrimaryZero(3000)
	nodes, discovery := startCluster(t, 2)
	client := connectForFollowUp(t, discovery, false)
	nodes[testNames[1]].multiWrongNodeFramesLeft.Store(100)
	added := swapInAdded(t, discovery, nodes, testNames[1])

	values := make(map[string]string, len(keys))
	for _, key := range keys {
		values[key] = "v"
	}
	if _, err := client.SetMany(values, 0); err != nil {
		t.Fatal(err)
	}
	for _, key := range keys {
		if !added.hasKey(key) {
			t.Fatalf("%s never reached the added owner", key)
		}
	}
	// A displaced replica refuses its whole share: the follow-up must not
	// turn that into a frame per key.
	if frames, limit := added.oCount.Load(), int32((len(keys)+399)/400); frames > limit {
		t.Fatalf("%d o frames for %d keys, want at most %d", frames, len(keys), limit)
	}
	if got := client.Stats().ReplicaWriteFailures; got != uint64(len(keys)) {
		t.Fatalf("ReplicaWriteFailures = %d, want %d", got, len(keys))
	}
}

func TestAReplicaRefusingABatchedTouchSendsThoseKeysToTheAddedOwner(t *testing.T) {
	for _, ttl := range []int64{30, 0} {
		t.Run(fmt.Sprint(ttl), func(t *testing.T) {
			keys := keysWithPrimaryZero(4)
			nodes, discovery := startCluster(t, 2)
			for _, node := range nodes {
				for _, key := range keys {
					node.store.Store(storeKey{"", key}, []byte("v"))
				}
			}
			client := connectForFollowUp(t, discovery, false)
			nodes[testNames[1]].multiWrongNodeFramesLeft.Store(1)
			added := swapInAdded(t, discovery, nodes, testNames[1])

			if _, err := client.TouchMany(keys, ttl); err != nil {
				t.Fatal(err)
			}
			frames := added.yFramesSeen()
			if len(frames) != 1 || frames[0].ttl != ttl || len(frames[0].keys) != len(keys) {
				t.Fatalf("added owner's y frames = %+v", frames)
			}
		})
	}
}

func TestAReplicaRefusingAFireAndForgetLegFollowsUpInTheBackground(t *testing.T) {
	t.Run("set", func(t *testing.T) {
		key := keysWithPrimaryZero(1)[0]
		nodes, discovery := startCluster(t, 2)
		client := connectForFollowUp(t, discovery, true)
		nodes[testNames[1]].setWrongNodeLeft.Store(1)
		added := swapInAdded(t, discovery, nodes, testNames[1])
		if err := client.Set(key, "v", 0); err != nil {
			t.Fatal(err)
		}
		waitFor(t, func() bool { return added.hasKey(key) }, "the detached leg never followed up")
	})
	t.Run("setMany", func(t *testing.T) {
		keys := keysWithPrimaryZero(500)
		nodes, discovery := startCluster(t, 2)
		client := connectForFollowUp(t, discovery, true)
		nodes[testNames[1]].multiWrongNodeFramesLeft.Store(100)
		added := swapInAdded(t, discovery, nodes, testNames[1])
		values := make(map[string]string, len(keys))
		for _, key := range keys {
			values[key] = "v"
		}
		if _, err := client.SetMany(values, 0); err != nil {
			t.Fatal(err)
		}
		waitFor(t, func() bool {
			for _, key := range keys {
				if !added.hasKey(key) {
					return false
				}
			}
			return true
		}, "the detached legs never followed up")
	})
}

func TestTwoReplicasRefusingAFireAndForgetWriteSendItToTheAddedOwnerOnce(t *testing.T) {
	// Replication 3: both detached replica legs answer `W` and follow up on
	// their own; the added owner is claimed by whichever comes first.
	names := []string{"n-one", "n-two", "n-three"}
	nodes := map[string]*mockNode{}
	var listed []discoveredNode
	for _, name := range names {
		nodes[name] = startMockNode(t, nil)
		listed = append(listed, discoveredNode{Name: name, Address: nodes[name].address()})
	}
	discovery := startMockDiscovery(t, listed, 3)
	client := connectForFollowUp(t, discovery, true)
	key := "shared-key"
	owners := newHashRing(names).Owners([]byte(key), 3)
	for _, replica := range owners[1:] {
		nodes[replica].setWrongNodeLeft.Store(1)
	}
	added := startMockNode(t, nil)
	var roster []discoveredNode
	for _, name := range owners[:2] {
		roster = append(roster, discoveredNode{Name: name, Address: nodes[name].address()})
	}
	roster = append(roster, discoveredNode{Name: addedName, Address: added.address()})
	discovery.setNodes(roster)

	if err := client.Set(key, "v", 0); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return added.hasKey(key) }, "never followed up")
	waitFor(t, func() bool { return client.Stats().ReplicaWriteFailures >= 2 }, "both refusals counted")
	time.Sleep(200 * time.Millisecond)
	if got := added.sCount.Load(); got != 1 {
		t.Fatalf("the added owner got %d sets, want 1", got)
	}
}

func TestABatchedSetWhosePrimaryAndReplicaBothRefuseReachesEachNewOwnerOnce(t *testing.T) {
	// The primary's `W` sends the keys to the retry pass, the replica's to
	// the follow-up: the follow-up runs after the retry pass, which has
	// already sent them to both new owners, so it sends nothing more (a
	// second copy could overwrite a newer concurrent write).
	keys := keysWithPrimaryZero(20)
	nodes, discovery := startCluster(t, 2)
	client := connectForFollowUp(t, discovery, false)
	for _, node := range nodes {
		node.multiWrongNodeFramesLeft.Store(1)
	}
	first, second := startMockNode(t, nil), startMockNode(t, nil)
	discovery.setNodes([]discoveredNode{
		{Name: "new-one", Address: first.address()},
		{Name: "new-two", Address: second.address()},
	})

	values := make(map[string]string, len(keys))
	for _, key := range keys {
		values[key] = "v"
	}
	if _, err := client.SetMany(values, 0); err != nil {
		t.Fatal(err)
	}
	for _, node := range []*mockNode{first, second} {
		for _, key := range keys {
			if !node.hasKey(key) {
				t.Fatalf("%s missing on a new owner", key)
			}
		}
		if got := node.oCount.Load(); got != 1 {
			t.Fatalf("a new owner got %d o frames, want 1", got)
		}
	}
}

func TestASetWhosePrimaryAndReplicaBothRefuseReachesEachNewOwnerOnce(t *testing.T) {
	// The primary's `W` reruns the write over the refreshed list, which
	// reaches the new owners itself: the replica's refusal must not send
	// it to them as well.
	key := keysWithPrimaryZero(1)[0]
	nodes, discovery := startCluster(t, 2)
	client := connectForFollowUp(t, discovery, false)
	for _, node := range nodes {
		node.setWrongNodeLeft.Store(1)
	}
	first, second := startMockNode(t, nil), startMockNode(t, nil)
	discovery.setNodes([]discoveredNode{
		{Name: "new-one", Address: first.address()},
		{Name: "new-two", Address: second.address()},
	})

	if err := client.Set(key, "v", 0); err != nil {
		t.Fatal(err)
	}
	for _, node := range []*mockNode{first, second} {
		if !node.hasKey(key) {
			t.Fatal("missing on a new owner")
		}
		if got := node.sCount.Load(); got != 1 {
			t.Fatalf("a new owner got %d sets, want 1", got)
		}
	}
}

func TestAFireAndForgetSetWhosePrimaryAndReplicaBothRefuseReachesEachNewOwnerOnce(t *testing.T) {
	// The detached replica leg waits for the primary's outcome: the
	// primary's `W` reruns the write over the refreshed list, so the leg
	// must not follow up as well.
	key := keysWithPrimaryZero(1)[0]
	nodes, discovery := startCluster(t, 2)
	client := connectForFollowUp(t, discovery, true)
	for _, node := range nodes {
		node.setWrongNodeLeft.Store(1)
	}
	first, second := startMockNode(t, nil), startMockNode(t, nil)
	discovery.setNodes([]discoveredNode{
		{Name: "new-one", Address: first.address()},
		{Name: "new-two", Address: second.address()},
	})

	if err := client.Set(key, "v", 0); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return client.Stats().ReplicaWriteFailures >= 1 }, "the refusal counted")
	// Past the forced-refresh interval a follow-up would wait out.
	time.Sleep(500 * time.Millisecond)
	for _, node := range []*mockNode{first, second} {
		if !node.hasKey(key) {
			t.Fatal("missing on a new owner")
		}
		if got := node.sCount.Load(); got != 1 {
			t.Fatalf("a new owner got %d sets, want 1", got)
		}
	}
}

func TestAFireAndForgetBatchedSetWhosePrimaryAndReplicaBothRefuseReachesEachNewOwnerOnce(t *testing.T) {
	// The detached replica leg follows up only after the passes, so its
	// claim sees what the retry pass sent.
	keys := keysWithPrimaryZero(20)
	nodes, discovery := startCluster(t, 2)
	client := connectForFollowUp(t, discovery, true)
	for _, node := range nodes {
		node.multiWrongNodeFramesLeft.Store(1)
	}
	// The replica's refusal arrives first, so a leg that did not wait would
	// claim the new owners before the retry pass.
	nodes[testNames[0]].oDelay.Store(int64(300 * time.Millisecond))
	first, second := startMockNode(t, nil), startMockNode(t, nil)
	discovery.setNodes([]discoveredNode{
		{Name: "new-one", Address: first.address()},
		{Name: "new-two", Address: second.address()},
	})

	values := make(map[string]string, len(keys))
	for _, key := range keys {
		values[key] = "v"
	}
	if _, err := client.SetMany(values, 0); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	for _, node := range []*mockNode{first, second} {
		for _, key := range keys {
			if !node.hasKey(key) {
				t.Fatalf("%s missing on a new owner", key)
			}
		}
		if got := node.oCount.Load(); got != 1 {
			t.Fatalf("a new owner got %d o frames, want 1", got)
		}
	}
}
