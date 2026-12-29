package nanocached

import (
	"errors"
	"testing"
	"time"
)

type detachedFollowUp struct {
	client    *Client
	discovery *mockDiscovery
	primary   *mockNode
	refusing  *mockNode
	added     *mockNode
	keys      []string
}

func (f *detachedFollowUp) store(key, value string) {
	for _, node := range []*mockNode{f.primary, f.refusing, f.added} {
		node.store.Store(storeKey{"", key}, []byte(value))
	}
}

func startDetachedFollowUp(t *testing.T) *detachedFollowUp {
	t.Helper()
	nodes, discovery := startCluster(t, 2)
	client := connectForFollowUp(t, discovery, true)
	f := &detachedFollowUp{client: client, discovery: discovery, primary: nodes[testNames[0]], refusing: nodes[testNames[1]]}
	ring := newHashRing([]string{testNames[0], addedName})
	for _, key := range keysWithPrimaryZero(200) {
		if ring.Owners([]byte(key), 2)[0] == addedName {
			f.keys = append(f.keys, key)
		}
	}
	f.added = swapInAdded(t, discovery, nodes, testNames[1])
	return f
}

func (f *detachedFollowUp) refuseWhileARefreshRuns(t *testing.T, write func()) {
	t.Helper()
	f.discovery.laterListDelay.Store(int64(200 * time.Millisecond))
	f.refusing.setWrongNodeLeft.Store(1)
	fetches := f.discovery.lCount.Load()
	if err := f.client.Set(f.keys[2], "opens the refresh", 0); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return f.discovery.lCount.Load() == fetches+1 }, "the first refresh to start")
	f.refusing.wrongNodeLeft.Store(100)
	f.refusing.multiWrongNodeFramesLeft.Store(100)
	write()
	waitFor(t, func() bool { return f.client.ownerNames(nil, []byte(f.keys[0]))[0] == addedName },
		"the first refresh to install the new list")
}

func TestADetachedFollowUpLeavesOutAKeyALaterCallHasWritten(t *testing.T) {
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	set := func(t *testing.T, c *Client, key, value string) { must(t, c.Set(key, value, 0)) }
	for _, round := range []struct {
		name    string
		stored  string
		earlier func(t *testing.T, c *Client, key string)
		later   func(t *testing.T, c *Client, key string)
		want    string
	}{
		{"set then set", "",
			func(t *testing.T, c *Client, key string) { set(t, c, key, "old") },
			func(t *testing.T, c *Client, key string) { set(t, c, key, "new") }, "new"},
		{"set then delete", "",
			func(t *testing.T, c *Client, key string) { set(t, c, key, "old") },
			func(t *testing.T, c *Client, key string) { _, err := c.Delete(key); must(t, err) }, ""},
		{"set then expiring touch", "",
			func(t *testing.T, c *Client, key string) { set(t, c, key, "old") },
			func(t *testing.T, c *Client, key string) { _, err := c.Touch(key, 0); must(t, err) }, ""},
		{"set then clear", "",
			func(t *testing.T, c *Client, key string) { set(t, c, key, "old") },
			func(t *testing.T, c *Client, _ string) { must(t, c.Namespace("").Clear()) }, ""},
		{"set then clear all", "",
			func(t *testing.T, c *Client, key string) { set(t, c, key, "old") },
			func(t *testing.T, c *Client, _ string) { must(t, c.ClearAll()) }, ""},
		{"delete then set", "old",
			func(t *testing.T, c *Client, key string) { _, err := c.Delete(key); must(t, err) },
			func(t *testing.T, c *Client, key string) { set(t, c, key, "new") }, "new"},
		{"expiring touch then set", "old",
			func(t *testing.T, c *Client, key string) { _, err := c.Touch(key, 0); must(t, err) },
			func(t *testing.T, c *Client, key string) { set(t, c, key, "new") }, "new"},
		{"increment then increment", "5",
			func(t *testing.T, c *Client, key string) { _, _, err := c.Incr(key, 1); must(t, err) },
			func(t *testing.T, c *Client, key string) { _, _, err := c.Incr(key, 5); must(t, err) }, "10"},
		{"conditional set then conditional delete", "",
			func(t *testing.T, c *Client, key string) {
				_, err := c.PutIfAbsent(key, []byte("old"), 0)
				must(t, err)
			},
			func(t *testing.T, c *Client, key string) {
				must(t, c.Set(key, "new", 0))
				_, token, _, err := c.GetWithToken(key)
				must(t, err)
				_, err = c.DeleteIfMatches(key, token)
				must(t, err)
			}, ""},
		{"batched set then set", "",
			func(t *testing.T, c *Client, key string) {
				_, err := c.SetMany(map[string]string{key: "old"}, 0)
				must(t, err)
			},
			func(t *testing.T, c *Client, key string) { set(t, c, key, "new") }, "new"},
		{"set then batched set", "",
			func(t *testing.T, c *Client, key string) { set(t, c, key, "old") },
			func(t *testing.T, c *Client, key string) {
				_, err := c.SetMany(map[string]string{key: "new"}, 0)
				must(t, err)
			}, "new"},
		{"batched expiring touch then set", "old",
			func(t *testing.T, c *Client, key string) { _, err := c.TouchMany([]string{key}, 0); must(t, err) },
			func(t *testing.T, c *Client, key string) { set(t, c, key, "new") }, "new"},
	} {
		t.Run(round.name, func(t *testing.T) {
			t.Parallel()
			f := startDetachedFollowUp(t)
			key, untouched := f.keys[0], f.keys[1]
			if round.stored != "" {
				f.store(key, round.stored)
			}
			f.refuseWhileARefreshRuns(t, func() {
				round.earlier(t, f.client, key)
				set(t, f.client, untouched, "kept")
			})
			round.later(t, f.client, key)
			if round.name != "set then clear" && round.name != "set then clear all" {
				waitFor(t, func() bool { return f.added.hasKey(untouched) }, "the follow-up of the key written once")
			}
			time.Sleep(700 * time.Millisecond)
			if got, _ := f.added.storedValue(key); got != round.want {
				t.Fatalf("the added owner holds %q, want %q", got, round.want)
			}
		})
	}
}

func TestADetachedFollowUpOfABatchLeavesOutOnlyTheKeysWrittenSince(t *testing.T) {
	f := startDetachedFollowUp(t)
	rewritten, untouched := f.keys[0], f.keys[1]
	f.refuseWhileARefreshRuns(t, func() {
		if _, err := f.client.SetMany(map[string]string{rewritten: "old", untouched: "kept"}, 0); err != nil {
			t.Fatal(err)
		}
	})
	if err := f.client.Set(rewritten, "new", 0); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return f.added.hasKey(untouched) }, "the follow-up of the key written once")
	if got, _ := f.added.storedValue(rewritten); got != "new" {
		t.Fatalf("the added owner holds %q, want new", got)
	}
}

func TestALaterCallThatWroteNothingDoesNotStopTheFollowUp(t *testing.T) {
	for _, round := range []struct {
		name    string
		earlier func(c *Client, key string) error
		later   func(c *Client, key string) (wrote bool, err error)
		want    string
	}{
		{"increment of a missing key",
			func(c *Client, key string) error { _, err := c.Delete(key); return err },
			func(c *Client, key string) (bool, error) { _, ok, err := c.Incr(key, 1); return ok, err }, ""},
		{"put if absent of a present key",
			func(c *Client, key string) error { return c.Set(key, "new", 0) },
			func(c *Client, key string) (bool, error) { return c.PutIfAbsent(key, []byte("other"), 0) }, "new"},
		{"conditional delete that does not match",
			func(c *Client, key string) error { return c.Set(key, "new", 0) },
			func(c *Client, key string) (bool, error) { return c.DeleteIfMatches(key, CasToken{}) }, "new"},
	} {
		t.Run(round.name, func(t *testing.T) {
			t.Parallel()
			f := startDetachedFollowUp(t)
			key := f.keys[0]
			f.store(key, "old")
			f.refuseWhileARefreshRuns(t, func() {
				if err := round.earlier(f.client, key); err != nil {
					t.Fatal(err)
				}
				if wrote, err := round.later(f.client, key); err != nil || wrote {
					t.Fatalf("the later call returned %v, %v, want false", wrote, err)
				}
			})
			waitFor(t, func() bool { got, _ := f.added.storedValue(key); return got == round.want },
				"the earlier write to reach the added owner")
		})
	}
}

func heldFollowUp(t *testing.T) (client *Client, earlier, later *writeCall, added *mockNode, key []byte) {
	t.Helper()
	nodes, discovery := startCluster(t, 2)
	client = connectForFollowUp(t, discovery, true)
	key = []byte(keysWithPrimaryZero(1)[0])
	added = swapInAdded(t, discovery, nodes, testNames[1])
	earlier = client.beginWrite(nil, key)
	earlier.settle(true)
	later = client.beginWrite(nil, key)
	return client, earlier, later, added, key
}

func setOp(key []byte) func(conn *connection, admit func() bool) error {
	return func(conn *connection, admit func() bool) error { return conn.setNS(nil, key, []byte("v"), -1, admit) }
}

func TestAFollowUpThatWaitsForALaterCallGivesItsBackgroundSlotBack(t *testing.T) {
	client, earlier, later, added, key := heldFollowUp(t)
	client.backgroundReplicaSem <- struct{}{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		slot := &backgroundSlot{c: client}
		defer slot.free()
		client.sendToAddedOwners(earlier, slot, nil, key, newSentOwners(testNames[:]), setOp(key))
	}()
	waitFor(t, func() bool { return len(client.waitingFollowUpSem) == 1 && len(client.backgroundReplicaSem) == 0 },
		"the follow-up to wait outside the background slots")
	later.settle(false)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the follow-up did not go on once the later call had written nothing")
	}
	if !added.hasKey(string(key)) {
		t.Fatal("the added owner was not sent the earlier write")
	}
	if got := len(client.waitingFollowUpSem) + len(client.backgroundReplicaSem); got != 0 {
		t.Fatalf("%d slots are still taken", got)
	}
	later.end()
	earlier.end()
}

func TestAnAwaitedFollowUpDoesNotWaitForALaterCall(t *testing.T) {
	client, earlier, later, added, key := heldFollowUp(t)
	started := time.Now()
	client.sendToAddedOwners(earlier, nil, nil, key, newSentOwners(testNames[:]), setOp(key))
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("the follow-up took %v, want it not to wait for the later call", elapsed)
	}
	if added.hasKey(string(key)) {
		t.Fatal("the added owner was sent the earlier write while the later call was not answered")
	}
	if got := client.Stats().ReplicaWriteFailures; got != 1 {
		t.Fatalf("ReplicaWriteFailures = %d, want the dropped follow-up counted", got)
	}
	later.end()
	earlier.end()
}

func TestAWriteDoesNotWaitForAFollowUpBeingSent(t *testing.T) {
	nodes, discovery := startCluster(t, 2)
	client := connectForFollowUp(t, discovery, true)
	ring := newHashRing([]string{testNames[0], addedName})
	var key string
	for _, candidate := range keysWithPrimaryZero(200) {
		if ring.Owners([]byte(candidate), 2)[0] == testNames[0] {
			key = candidate
			break
		}
	}
	added := swapInAdded(t, discovery, nodes, testNames[1])
	added.setDelay.Store(int64(1500 * time.Millisecond))
	nodes[testNames[1]].wrongNodeLeft.Store(100)
	if err := client.Set(key, "old", 0); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return added.dataRequestCount.Load() == 1 }, "the follow-up to be sent")
	started := time.Now()
	if err := client.Set(key, "new", 0); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed > 700*time.Millisecond {
		t.Fatalf("the write took %v, want it not to wait for the follow-up", elapsed)
	}
	waitFor(t, func() bool { got, _ := added.storedValue(key); return added.sCount.Load() == 2 && got == "new" }, "the newer write")
}

func TestALaterTouchThatKeepsTheKeyDoesNotStopTheFollowUp(t *testing.T) {
	f := startDetachedFollowUp(t)
	f.refuseWhileARefreshRuns(t, func() {
		if err := f.client.Set(f.keys[0], "v", 0); err != nil {
			t.Fatal(err)
		}
	})
	if _, err := f.client.Touch(f.keys[0], 60); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return f.added.hasKey(f.keys[0]) }, "the follow-up")
}

func startThreeNodeDrop(t *testing.T, config Config) (client *Client, key string, dropped, promoted, last *mockNode, drop func()) {
	t.Helper()
	names := []string{"n-one", "n-two", "n-three"}
	nodes := map[string]*mockNode{}
	var listed []discoveredNode
	for _, name := range names {
		nodes[name] = startMockNode(t, nil)
		listed = append(listed, discoveredNode{Name: name, Address: nodes[name].address()})
	}
	discovery := startMockDiscovery(t, listed, 2)
	config.Addresses = []Address{addr(discovery.address())}
	client, err := Connect(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	time.Sleep(250 * time.Millisecond)
	key = "k"
	ranked := newHashRing(names).Owners([]byte(key), 3)
	drop = func() {
		var rest []discoveredNode
		for _, node := range listed {
			if node.Name != ranked[0] {
				rest = append(rest, node)
			}
		}
		discovery.setNodes(rest)
		client.maybeRefresh(true)
	}
	return client, key, nodes[ranked[0]], nodes[ranked[1]], nodes[ranked[2]], drop
}

func TestGetManyAsksThePromotedOwnerWhenARefreshDropsThePrimaryMidCall(t *testing.T) {
	client, key, dropped, promoted, _, drop := startThreeNodeDrop(t, Config{})
	promoted.store.Store(storeKey{"", key}, []byte("v"))
	dropped.goSilentAfterHandshake()
	var got map[string]string
	wait := inBackground(t, func() (err error) {
		got, err = client.GetMany([]string{key})
		return err
	})
	waitFor(t, func() bool { return dropped.silentHeld.Load() >= 1 }, "the read to reach the old primary")
	drop()
	if err := wait(); err != nil {
		t.Fatal(err)
	}
	if got[key] != "v" {
		t.Fatalf("GetMany = %v, want the value the new primary holds", got)
	}
}

func TestGetManyStillAsksTheReplicaWhenThePrimaryFailsButStaysListed(t *testing.T) {
	client, key, dropped, promoted, last, _ := startThreeNodeDrop(t, Config{})
	promoted.store.Store(storeKey{"", key}, []byte("v"))
	dropped.close()
	got, err := client.GetMany([]string{key})
	if err != nil || got[key] != "v" {
		t.Fatalf("GetMany = %v, %v", got, err)
	}
	if asked := last.mCount.Load(); asked != 0 {
		t.Fatalf("a node that owns nothing was asked %d times", asked)
	}
}

func TestAnExpiringTouchReachesThePromotedOwnerWhenARefreshDropsThePrimaryMidCall(t *testing.T) {
	previous := requestTimeout
	requestTimeout = 300 * time.Millisecond
	t.Cleanup(func() { requestTimeout = previous })
	for _, call := range []struct {
		name string
		do   func(c *Client, key string) error
	}{
		{"Touch", func(c *Client, key string) error { _, err := c.Touch(key, 0); return err }},
		{"GetAndTouch", func(c *Client, key string) error { _, _, err := c.GetAndTouch(key, 0); return err }},
	} {
		t.Run(call.name, func(t *testing.T) {
			client, key, dropped, promoted, last, drop := startThreeNodeDrop(t, Config{})
			for _, node := range []*mockNode{dropped, promoted, last} {
				node.store.Store(storeKey{"", key}, []byte("v"))
			}
			dropped.goSilentAfterHandshake()
			wait := inBackground(t, func() error { return call.do(client, key) })
			waitFor(t, func() bool { return dropped.silentHeld.Load() >= 1 }, "the call to reach the old primary")
			drop()
			if err := wait(); !errors.Is(err, ErrConnectionLost) || !errors.Is(err, errRequestTimedOut) {
				t.Fatalf("err = %v, want the request timeout of the dropped primary", err)
			}
			if promoted.hasKey(key) || last.hasKey(key) {
				t.Fatalf("still held: new primary %v, new replica %v", promoted.hasKey(key), last.hasKey(key))
			}
		})
	}
}

func TestADeleteReachesTheLastOwnerWhenRefreshesDropBothPrimariesItWasSentTo(t *testing.T) {
	names := []string{"n-one", "n-two", "n-three"}
	key := "k"
	ranked := newHashRing(names).Owners([]byte(key), 3)
	nodes := map[string]*mockNode{}
	var listed []discoveredNode
	for _, name := range ranked {
		nodes[name] = startMockNode(t, nil)
		nodes[name].store.Store(storeKey{"", key}, []byte("v"))
		listed = append(listed, discoveredNode{Name: name, Address: nodes[name].address()})
	}
	discovery := startMockDiscovery(t, listed, 2)
	client := connectForFollowUp(t, discovery, false)
	first, second, last := nodes[ranked[0]], nodes[ranked[1]], nodes[ranked[2]]
	first.goSilentAfterHandshake()
	second.goSilentAfterHandshake()
	wait := inBackground(t, func() error { _, err := client.Delete(key); return err })

	waitFor(t, func() bool { return first.silentHeld.Load() >= 1 }, "the delete to reach the first primary")
	discovery.setNodes(listed[1:])
	client.maybeRefresh(true)
	waitFor(t, func() bool { return second.silentHeld.Load() >= 1 }, "the retry to reach the second primary")
	discovery.setNodes(listed[2:])
	time.Sleep(forcedRefreshMinInterval + 50*time.Millisecond)
	client.maybeRefresh(true)

	if err := wait(); !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("err = %v, want ErrConnectionLost", err)
	}
	if last.hasKey(key) {
		t.Fatal("the remaining owner still holds the deleted value")
	}
}

func TestReadRepairProbesANewPrimaryThatJoinedWhileTheOldOneAnsweredAMiss(t *testing.T) {
	nodes, discovery := startCluster(t, 2)
	client, err := Connect(Config{Addresses: []Address{addr(discovery.address())}, ReadRepair: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	time.Sleep(250 * time.Millisecond)
	ring := newHashRing([]string{testNames[0], addedName})
	var key string
	for _, candidate := range keysWithPrimaryZero(50) {
		if ring.Owners([]byte(candidate), 2)[0] == addedName {
			key = candidate
			break
		}
	}
	old := nodes[testNames[0]]
	old.delayGets(300 * time.Millisecond)
	added := swapInAdded(t, discovery, nodes, testNames[1])
	added.store.Store(storeKey{"", key}, []byte("v"))
	var value string
	var ok bool
	wait := inBackground(t, func() (err error) {
		value, ok, err = client.Get(key)
		return err
	})
	time.Sleep(50 * time.Millisecond)
	client.maybeRefresh(true)
	if err := wait(); err != nil {
		t.Fatal(err)
	}
	if !ok || value != "v" {
		t.Fatalf("Get = %q, %v, want the value the new primary holds", value, ok)
	}
	time.Sleep(200 * time.Millisecond)
	if old.hasKey(key) || added.sCount.Load()+added.kCount.Load() != 0 {
		t.Fatalf("a repair was written although the primary holds the value")
	}
}
