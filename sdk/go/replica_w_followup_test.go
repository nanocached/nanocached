package nanocached

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"
)

// ── Issue #2308: a replica's `W` sends the write to the added owner ──
// (Issue #2332, at the end: so does a leg failed by the refresh that
// dropped its member.)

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

// ── Issue #2332: a leg failed by the refresh that dropped its member ──

// inBackground runs call in a goroutine and returns a function that waits
// for it, at most 5 s, and returns its error.
func inBackground(t *testing.T, call func() error) func() error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- call() }()
	return func() error {
		t.Helper()
		select {
		case err := <-done:
			return err
		case <-time.After(5 * time.Second):
			t.Fatal("the call never returned")
			return nil
		}
	}
}

// dropTheReplicaMidLeg waits until the silent replica holds the leg's
// frame, then forces the refresh that installs discovery's new list (the
// replica swapped out) and closes the replica's connection, failing the
// leg with a lost connection.
func dropTheReplicaMidLeg(t *testing.T, client *Client, replica *mockNode) {
	t.Helper()
	waitFor(t, func() bool { return replica.silentHeld.Load() >= 1 }, "the replica leg to reach the replica")
	client.maybeRefresh(true)
}

func TestASetWhoseReplicaIsDroppedMidLegReachesTheAddedOwner(t *testing.T) {
	key := keysWithPrimaryZero(1)[0]
	nodes, discovery := startCluster(t, 2)
	client := connectForFollowUp(t, discovery, false)
	replica := nodes[testNames[1]]
	replica.goSilentAfterHandshake()
	added := swapInAdded(t, discovery, nodes, testNames[1])

	wait := inBackground(t, func() error { return client.Set(key, "v", 0) })
	dropTheReplicaMidLeg(t, client, replica)
	if err := wait(); err != nil {
		t.Fatal(err)
	}
	// Before Set returned, not eventually.
	if !added.hasKey(key) {
		t.Fatal("the added owner never got the write")
	}
	if !nodes[testNames[0]].hasKey(key) {
		t.Fatal("the primary never got the write")
	}
	if got := client.Stats().ReplicaWriteFailures; got != 1 {
		t.Fatalf("ReplicaWriteFailures = %d, want 1", got)
	}
}

func TestADeleteWhoseReplicaIsDroppedMidLegReachesTheAddedOwner(t *testing.T) {
	key := keysWithPrimaryZero(1)[0]
	nodes, discovery := startCluster(t, 2)
	client := connectForFollowUp(t, discovery, false)
	added := startMockNode(t, nil)
	for _, node := range []*mockNode{nodes[testNames[0]], nodes[testNames[1]], added} {
		node.store.Store(storeKey{"", key}, []byte("v"))
	}
	replica := nodes[testNames[1]]
	replica.goSilentAfterHandshake()
	discovery.setNodes([]discoveredNode{
		{Name: testNames[0], Address: nodes[testNames[0]].address()},
		{Name: addedName, Address: added.address()},
	})

	var existed bool
	wait := inBackground(t, func() error {
		var err error
		existed, err = client.Delete(key)
		return err
	})
	dropTheReplicaMidLeg(t, client, replica)
	if err := wait(); err != nil || !existed {
		t.Fatalf("Delete = %v, %v", existed, err)
	}
	if added.hasKey(key) {
		t.Fatal("the added owner still holds the key")
	}
	if nodes[testNames[0]].hasKey(key) {
		t.Fatal("the primary still holds the key")
	}
}

func TestAFireAndForgetLegDroppedMidLegFollowsUpInTheBackground(t *testing.T) {
	key := keysWithPrimaryZero(1)[0]
	nodes, discovery := startCluster(t, 2)
	client := connectForFollowUp(t, discovery, true)
	replica := nodes[testNames[1]]
	replica.goSilentAfterHandshake()
	added := swapInAdded(t, discovery, nodes, testNames[1])

	if err := inBackground(t, func() error { return client.Set(key, "v", 0) })(); err != nil {
		t.Fatal(err)
	}
	dropTheReplicaMidLeg(t, client, replica)
	waitFor(t, func() bool { return added.hasKey(key) }, "the detached leg to follow up")
}

func TestABatchedSetWhoseReplicaIsDroppedMidLegReachesTheAddedOwner(t *testing.T) {
	// More than one chunk: the replica holds the first, and the keys of
	// the chunks never sent count as refused too.
	keys := keysWithPrimaryZero(500)
	nodes, discovery := startCluster(t, 2)
	client := connectForFollowUp(t, discovery, false)
	replica := nodes[testNames[1]]
	replica.goSilentAfterHandshake()
	added := swapInAdded(t, discovery, nodes, testNames[1])

	values := make(map[string]string, len(keys))
	for _, key := range keys {
		values[key] = "v"
	}
	wait := inBackground(t, func() error { _, err := client.SetMany(values, 0); return err })
	dropTheReplicaMidLeg(t, client, replica)
	if err := wait(); err != nil {
		t.Fatal(err)
	}
	for _, key := range keys {
		if !added.hasKey(key) {
			t.Fatalf("%s never reached the added owner", key)
		}
	}
	if got := client.Stats().ReplicaWriteFailures; got != uint64(len(keys)) {
		t.Fatalf("ReplicaWriteFailures = %d, want %d", got, len(keys))
	}
}

func TestABatchedTouchWhoseReplicaIsDroppedMidLegReachesTheAddedOwner(t *testing.T) {
	// TTL 30 sends the replica's frame in the passes, TTL 0 after the
	// primary has answered (touchReplicasAfterPrimary).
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
			replica := nodes[testNames[1]]
			replica.goSilentAfterHandshake()
			added := swapInAdded(t, discovery, nodes, testNames[1])

			wait := inBackground(t, func() error { _, err := client.TouchMany(keys, ttl); return err })
			dropTheReplicaMidLeg(t, client, replica)
			if err := wait(); err != nil {
				t.Fatal(err)
			}
			frames := added.yFramesSeen()
			if len(frames) != 1 || frames[0].ttl != ttl || len(frames[0].keys) != len(keys) {
				t.Fatalf("added owner's y frames = %+v", frames)
			}
		})
	}
}

func TestALegWhoseConnectionDropsWhileItsMemberStaysListedIsNotFollowedUp(t *testing.T) {
	key := keysWithPrimaryZero(1)[0]
	nodes, discovery := startCluster(t, 2)
	client := connectForFollowUp(t, discovery, false)
	replica := nodes[testNames[1]]
	replica.goSilentAfterHandshake()
	fetches := discovery.lCount.Load()

	wait := inBackground(t, func() error { return client.Set(key, "v", 0) })
	waitFor(t, func() bool { return replica.silentHeld.Load() >= 1 }, "the replica leg to reach the replica")
	// The node dies (its listener too, so the leg's redial fails) while
	// discovery still lists it.
	replica.close()
	if err := wait(); err != nil {
		t.Fatal(err)
	}
	if got := client.Stats().ReplicaWriteFailures; got != 1 {
		t.Fatalf("ReplicaWriteFailures = %d, want 1", got)
	}
	if got := discovery.lCount.Load(); got != fetches {
		t.Fatalf("node-list fetches = %d, want %d: a still-listed member was followed up", got, fetches)
	}
}

// ── Issue #2342: Close() does not wait out a silent primary's request
// timeout for a detached follow-up still waiting on its answer ──

// closePromptly closes client while call (a write whose primary is silent)
// is in flight, and fails unless Close() returns within 2 s. It waits for
// Close() at most 5 s, then (bounded by inBackground) for the call, which
// closing fails.
func closePromptly(t *testing.T, client *Client, call func() error) {
	t.Helper()
	// The refused leg has had its answer before Close() starts.
	time.Sleep(50 * time.Millisecond)
	started := time.Now()
	closed := make(chan struct{})
	go func() {
		client.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close() did not return within 5 s")
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("Close() took %v", elapsed)
	}
	_ = call()
}

func TestCloseDoesNotWaitForASilentPrimaryBehindARefusedDetachedLeg(t *testing.T) {
	key := keysWithPrimaryZero(1)[0]
	nodes, discovery := startCluster(t, 2)
	client := connectForFollowUp(t, discovery, true)
	nodes[testNames[0]].goSilentAfterHandshake()
	replica := nodes[testNames[1]]
	replica.setWrongNodeLeft.Store(1)
	added := swapInAdded(t, discovery, nodes, testNames[1])

	call := inBackground(t, func() error { return client.Set(key, "v", 0) })
	waitFor(t, func() bool { return replica.setWrongNodeLeft.Load() == 0 }, "the replica leg to be refused")
	closePromptly(t, client, call)
	if got := added.dataRequestsReceived(); got != 0 {
		t.Fatalf("the added owner got %d requests from a closing client", got)
	}
}

func TestCloseDoesNotWaitForASilentPrimaryBehindARefusedDetachedBatchLeg(t *testing.T) {
	for _, op := range []string{"setMany", "touchMany"} {
		t.Run(op, func(t *testing.T) {
			keys := keysWithPrimaryZero(5)
			nodes, discovery := startCluster(t, 2)
			for _, node := range nodes {
				for _, key := range keys {
					node.store.Store(storeKey{"", key}, []byte("v"))
				}
			}
			client := connectForFollowUp(t, discovery, true)
			nodes[testNames[0]].goSilentAfterHandshake()
			replica := nodes[testNames[1]]
			replica.multiWrongNodeFramesLeft.Store(1)
			added := swapInAdded(t, discovery, nodes, testNames[1])

			var call func() error
			if op == "setMany" {
				values := make(map[string]string, len(keys))
				for _, key := range keys {
					values[key] = "v"
				}
				call = inBackground(t, func() error { _, err := client.SetMany(values, 0); return err })
			} else {
				call = inBackground(t, func() error { _, err := client.TouchMany(keys, 30); return err })
			}
			waitFor(t, func() bool { return replica.multiWrongNodeFramesLeft.Load() == 0 }, "the replica leg to be refused")
			closePromptly(t, client, call)
			if got := added.dataRequestsReceived(); got != 0 {
				t.Fatalf("the added owner got %d requests from a closing client", got)
			}
		})
	}
}

// ── A batch follows up only the keys whose primary answered them ──

const secondAddedName = "c4d6e8f0-1a3b-4c5d-9e7f-2b4d6f8a0c1e"

// keysWithPrimaryZeroThroughTwoSwaps returns keys whose primary is
// testNames[0] under the two-node list and under both lists that replace
// the replica (with addedName, then with secondAddedName): a key its
// primary refuses is retried on the same node.
func keysWithPrimaryZeroThroughTwoSwaps(count int) []string {
	first := newHashRing([]string{testNames[0], addedName})
	second := newHashRing([]string{testNames[0], secondAddedName})
	var keys []string
	for _, key := range keysWithPrimaryZero(count * 20) {
		if first.Owners([]byte(key), 2)[0] == testNames[0] && second.Owners([]byte(key), 2)[0] == testNames[0] {
			keys = append(keys, key)
			if len(keys) == count {
				break
			}
		}
	}
	return keys
}

func TestABatchFollowsUpOnlyTheKeysWhosePrimaryAnsweredThem(t *testing.T) {
	// The primary refuses one key on both passes, the replica every key.
	// The list changes twice: once before the call (the replica swapped for
	// added, which the retry pass sends the refused key to) and once while
	// the retry pass waits on the primary (added swapped for added2, which
	// only the follow-up reaches). A follow-up of the key the primary never
	// took would land on added2 after the call had already failed it.
	for _, round := range []struct {
		op            string
		fireAndForget bool
	}{{"setMany", false}, {"setMany", true}, {"touchMany", false}, {"touchMany", true}} {
		t.Run(fmt.Sprintf("%s/fireAndForget=%v", round.op, round.fireAndForget), func(t *testing.T) {
			keys := keysWithPrimaryZeroThroughTwoSwaps(6)
			if len(keys) != 6 {
				t.Fatalf("found %d keys", len(keys))
			}
			failed := keys[0]
			nodes, discovery := startCluster(t, 2)
			if round.op == "touchMany" {
				for _, node := range nodes {
					for _, key := range keys {
						node.store.Store(storeKey{"", key}, []byte("v"))
					}
				}
			}
			client := connectForFollowUp(t, discovery, round.fireAndForget)
			primary, replica := nodes[testNames[0]], nodes[testNames[1]]
			primary.multiWrongNodeKey.Store(failed)
			primary.multiWrongNodeLeft.Store(2)
			// Past the forced-refresh spacing, so the follow-up's refresh
			// fetches the list swapped in while the retry pass waits.
			primary.oDelay.Store(int64(500 * time.Millisecond))
			primary.touchDelay.Store(int64(500 * time.Millisecond))
			replica.multiWrongNodeFramesLeft.Store(100)
			added := swapInAdded(t, discovery, nodes, testNames[1])
			added2 := startMockNode(t, nil)

			var call func() error
			if round.op == "setMany" {
				values := make(map[string]string, len(keys))
				for _, key := range keys {
					values[key] = "v"
				}
				call = inBackground(t, func() error { _, err := client.SetMany(values, 0); return err })
			} else {
				call = inBackground(t, func() error { _, err := client.TouchMany(keys, 30); return err })
			}
			// The retry pass has reached added: swap it out.
			waitFor(t, func() bool { return added.oCount.Load()+int32(len(added.yFramesSeen())) >= 1 }, "the retry pass to reach added")
			discovery.setNodes([]discoveredNode{
				{Name: testNames[0], Address: primary.address()},
				{Name: secondAddedName, Address: added2.address()},
			})
			if err := call(); !errors.Is(err, ErrWrongNode) {
				t.Fatalf("err = %v, want ErrWrongNode", err)
			}
			reached := func() []string {
				var got []string
				if round.op == "setMany" {
					for _, key := range keys {
						if added2.hasKey(key) {
							got = append(got, key)
						}
					}
					return got
				}
				for _, frame := range added2.yFramesSeen() {
					got = append(got, frame.keys...)
				}
				return got
			}
			// The other keys are followed up (before the call returned, or
			// by the detached leg soon after).
			waitFor(t, func() bool { return len(reached()) >= len(keys)-1 }, "the other keys to be followed up")
			time.Sleep(200 * time.Millisecond)
			if got := reached(); slices.Contains(got, failed) || len(got) != len(keys)-1 {
				t.Fatalf("added2 got %v; the key whose primary refused it (%s) must not be among them", got, failed)
			}
		})
	}
}

func TestABatchedTouchWhosePrimaryAnsweredEnIsNotFollowedUp(t *testing.T) {
	keys := keysWithPrimaryZero(3)
	primary := startMockNodeOpts(t, nil, mockNodeOpts{withoutMultiTouch: true})
	replica := startMockNode(t, nil)
	nodes := map[string]*mockNode{testNames[0]: primary, testNames[1]: replica}
	for _, node := range nodes {
		for _, key := range keys {
			node.store.Store(storeKey{"", key}, []byte("v"))
		}
	}
	discovery := startMockDiscovery(t, []discoveredNode{
		{Name: testNames[0], Address: primary.address()},
		{Name: testNames[1], Address: replica.address()},
	}, 2)
	client := connectForFollowUp(t, discovery, false)
	replica.multiWrongNodeFramesLeft.Store(1)
	added := swapInAdded(t, discovery, nodes, testNames[1])

	if _, err := client.TouchMany(keys, 30); !errors.Is(err, ErrServerTooOldBatch) {
		t.Fatalf("err = %v, want ErrServerTooOldBatch", err)
	}
	if frames := added.yFramesSeen(); len(frames) != 0 {
		t.Fatalf("the added owner got %+v for keys whose primary answered En", frames)
	}
}

func TestAnExpiringBatchedTouchWhosePrimaryReplyWasLostIsStillFollowedUp(t *testing.T) {
	// The primary's reply is lost after the frame was written, so the keys
	// may be expired there: the other owners are expired too, and an owner
	// the list adds in place of a refusing replica must be as well.
	keys := keysWithPrimaryZero(3)
	nodes, discovery := startCluster(t, 2)
	for _, node := range nodes {
		for _, key := range keys {
			node.store.Store(storeKey{"", key}, []byte("v"))
		}
	}
	client := connectForFollowUp(t, discovery, false)
	nodes[testNames[0]].failMultiTouchAfter(0)
	nodes[testNames[1]].multiWrongNodeFramesLeft.Store(1)
	added := swapInAdded(t, discovery, nodes, testNames[1])

	if _, err := client.TouchMany(keys, 0); !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("err = %v, want ErrConnectionLost", err)
	}
	frames := added.yFramesSeen()
	if len(frames) != 1 || frames[0].ttl != 0 || len(frames[0].keys) != len(keys) {
		t.Fatalf("added owner's y frames = %+v", frames)
	}
}
