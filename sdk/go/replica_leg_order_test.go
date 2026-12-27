package nanocached

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
)

func TestBothOwnersEndWithTheLaterOfTwoWrites(t *testing.T) {
	const callers, keysPerCaller = 8, 4000
	set := func(value string) func(c *Client, key string) error {
		return func(c *Client, key string) error { return c.Set(key, value, 0) }
	}
	setMany := func(value string) func(c *Client, key string) error {
		return func(c *Client, key string) error { _, err := c.SetMany(map[string]string{key: value}, 0); return err }
	}
	remove := func(c *Client, key string) error { _, err := c.Delete(key); return err }
	for _, pair := range []struct {
		name           string
		earlier, later func(c *Client, key string) error
		want           string
	}{
		{"set, set", set("1"), set("2"), "2"},
		{"set, delete", set("1"), remove, ""},
		{"delete, set", remove, set("2"), "2"},
		{"set, expiring touch", set("1"), func(c *Client, key string) error { _, err := c.Touch(key, 0); return err }, ""},
		{"set, incr", set("1"), func(c *Client, key string) error { _, _, err := c.Incr(key, 1); return err }, "2"},
		{"set, setMany", set("1"), setMany("2"), "2"},
		{"setMany, set", setMany("1"), set("2"), "2"},
	} {
		t.Run(pair.name, func(t *testing.T) {
			nodes, discovery := startCluster(t, 2)
			client := connectForFollowUp(t, discovery, true)
			var running sync.WaitGroup
			for caller := range callers {
				running.Add(1)
				go func() {
					defer running.Done()
					for i := range keysPerCaller {
						key := fmt.Sprintf("k%d-%d", caller, i)
						if err := errors.Join(pair.earlier(client, key), pair.later(client, key)); err != nil {
							t.Errorf("%s: %v", key, err)
							return
						}
					}
				}()
			}
			running.Wait()
			client.Close()
			if failures := client.Stats().ReplicaWriteFailures; failures != 0 {
				t.Errorf("ReplicaWriteFailures = %d, want 0", failures)
			}
			wrong := 0
			for caller := range callers {
				for i := range keysPerCaller {
					for _, node := range nodes {
						got := ""
						if stored, ok := node.store.Load(storeKey{"", fmt.Sprintf("k%d-%d", caller, i)}); ok {
							got = string(stored.([]byte))
						}
						if got != pair.want {
							wrong++
						}
					}
				}
			}
			if wrong != 0 {
				t.Errorf("%d copies do not hold the later write", wrong)
			}
		})
	}
}

func TestALegIsLeftOutOnlyBehindALaterWriteOfItsKeyToItsNode(t *testing.T) {
	k, x := [][]byte{[]byte("k")}, [][]byte{[]byte("x")}
	for _, round := range []struct {
		name  string
		begin func(o *writeOrder) *writeCall
		first bool
		node  string
		sent  bool
	}{
		{name: "a later write sent to the same node", begin: func(o *writeOrder) *writeCall { return o.begin(nil, k, true) }, node: "a", sent: false},
		{name: "a later write sent to another node", begin: func(o *writeOrder) *writeCall { return o.begin(nil, k, true) }, node: "b", sent: true},
		{name: "a later write of another key", begin: func(o *writeOrder) *writeCall { return o.begin(nil, x, true) }, node: "a", sent: true},
		{name: "a later touch that keeps the key", begin: func(o *writeOrder) *writeCall { return o.begin(nil, k, false) }, node: "a", sent: true},
		{name: "a write that began before the first was answered", begin: func(o *writeOrder) *writeCall { return o.begin(nil, k, true) }, first: true, node: "a", sent: true},
		{name: "a clear", begin: func(o *writeOrder) *writeCall { return o.beginClear(func(ns string) bool { return ns == "" }) }, node: "a", sent: false},
		{name: "a clear of another namespace", begin: func(o *writeOrder) *writeCall { return o.beginClear(func(ns string) bool { return ns == "ns" }) }, node: "a", sent: true},
	} {
		t.Run(round.name, func(t *testing.T) {
			order := &writeOrder{keys: map[scopedKey]*keyWrites{}}
			earlier := order.begin(nil, k, true)
			var later *writeCall
			if round.first {
				later = round.begin(order)
				earlier.settle(true)
			} else {
				earlier.settle(true)
				later = round.begin(order)
			}
			leg := earlier.legTo("a")
			if !leg() {
				t.Fatal("the leg was left out although the later call had not been sent")
			}
			later.legTo(round.node)()
			if got := leg(); got != round.sent {
				t.Fatalf("sent = %v, want %v", got, round.sent)
			}
			later.end()
			earlier.end()
			if len(order.keys) != 0 {
				t.Fatalf("%d keys are still tracked with no call left", len(order.keys))
			}
		})
	}
}

func TestABatchLegLeavesOutOnlyTheOvertakenKeys(t *testing.T) {
	nodes, discovery := startCluster(t, 2)
	client := connectForFollowUp(t, discovery, true)
	keys := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
	values := [][]byte{[]byte("1"), []byte("1"), []byte("1")}
	batch := client.beginWrite(nil, keys...)
	batch.settle(true)
	name := testNames[1]
	client.beginWrite(nil, keys[1]).legTo(name)()
	overtaken := batch.batchLegTo(name, nil)
	if overtaken.check(keys) {
		t.Fatal("a frame with an overtaken key was admitted")
	}
	entries, err := client.multiSetChunked(name, nil, keys, values, -1, overtaken)
	if err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(entries, func(entry multiEntry) bool { return !entry.ok }) {
		t.Fatalf("entries = %+v, want none left unanswered", entries)
	}
	for i, want := range []bool{true, false, true} {
		if _, stored := nodes[name].store.Load(storeKey{"", string(keys[i])}); stored != want {
			t.Errorf("%s stored = %v, want %v", keys[i], stored, want)
		}
	}
}

func TestAnOlderLegIsLeftOutOnceALaterCallHasWrittenOnItsNode(t *testing.T) {
	key, keys := "k", []string{"k"}
	for _, later := range []struct {
		name  string
		write func(c *Client) error
		sent  bool
	}{
		{name: "Incr", write: func(c *Client) error { _, _, err := c.Incr(key, 1); return err }},
		{name: "ReplaceIfPresent", write: func(c *Client) error { _, err := c.ReplaceIfPresent(key, []byte("2"), 0); return err }},
		{name: "DeleteIfMatches", write: func(c *Client) error {
			_, token, _, err := c.GetWithToken(key)
			if err != nil {
				return err
			}
			_, err = c.DeleteIfMatches(key, token)
			return err
		}},
		{name: "GetAndTouch", write: func(c *Client) error { _, _, err := c.GetAndTouch(key, 0); return err }},
		{name: "GetManyAndTouch", write: func(c *Client) error { _, err := c.GetManyAndTouch(keys, 0); return err }},
		{name: "TouchMany", write: func(c *Client) error { _, err := c.TouchMany(keys, 0); return err }},
		{name: "a refused PutIfAbsent", write: func(c *Client) error { _, err := c.PutIfAbsent(key, []byte("2"), 0); return err }, sent: true},
	} {
		t.Run(later.name, func(t *testing.T) {
			_, discovery := startCluster(t, 2)
			client := connectForFollowUp(t, discovery, true)
			if err := client.Set(key, "1", 0); err != nil {
				t.Fatal(err)
			}
			earlier := client.beginWrite(nil, []byte(key))
			earlier.settle(true)
			if err := later.write(client); err != nil {
				t.Fatal(err)
			}
			primary := client.ownerNames(nil, []byte(key))[0]
			if got := earlier.legTo(primary)(); got != later.sent {
				t.Errorf("sent to the primary = %v, want %v", got, later.sent)
			}
			client.Close()
			for _, node := range testNames[:2] {
				if got := earlier.legTo(node)(); got != later.sent {
					t.Errorf("sent to %s = %v, want %v", node, got, later.sent)
				}
			}
		})
	}
}

func TestAFollowUpOvertakesOlderLegsToItsNode(t *testing.T) {
	order := &writeOrder{keys: map[scopedKey]*keyWrites{}}
	k := [][]byte{[]byte("k")}
	earlier := order.begin(nil, k, true)
	earlier.settle(true)
	later := order.begin(nil, k, true)
	later.settle(true)
	if !later.admits("a", nil, k)() {
		t.Fatal("the follow-up was not admitted")
	}
	if earlier.legTo("a")() || !earlier.legTo("b")() {
		t.Fatal("the older leg must be left out on the follow-up's node only")
	}
}

func TestAWriteThatNeverReachedTheNewPrimaryDoesNotStopAnOlderLegToIt(t *testing.T) {
	client, key, dropped, promoted, _, drop := startThreeNodeDrop(t, Config{FireAndForgetReplicas: true})
	promoted.store.Store(storeKey{"", key}, []byte("held before"))
	earlier := client.beginWrite(nil, []byte(key))
	earlier.settle(true)
	defer earlier.end()
	dropped.goSilentAfterHandshake()
	wait := inBackground(t, func() error { _, err := client.Delete(key); return err })
	waitFor(t, func() bool { return dropped.silentHeld.Load() >= 1 }, "the delete to reach the old primary")
	promoted.close()
	drop()
	if err := wait(); !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("err = %v, want ErrConnectionLost", err)
	}
	if !promoted.hasKey(key) {
		t.Fatal("the delete reached the new primary")
	}
	if !earlier.legTo(client.ownerNames(nil, []byte(key))[0])() {
		t.Fatal("the older leg to the new primary was left out behind a delete that never reached it")
	}
}

func TestAnOlderLegIsLeftOutOnceTheReplyToALaterCallIsLost(t *testing.T) {
	const key = "k"
	for _, later := range []struct {
		name  string
		write func(c *Client) error
	}{
		{"Incr", func(c *Client) error { _, _, err := c.Incr(key, 1); return err }},
		{"ReplaceIfPresent", func(c *Client) error { _, err := c.ReplaceIfPresent(key, []byte("2"), 0); return err }},
		{"DeleteIfMatches", func(c *Client) error {
			_, err := c.DeleteIfMatches(key, CasToken{digest: ContentDigest([]byte("1"))})
			return err
		}},
	} {
		t.Run(later.name, func(t *testing.T) {
			nodes, discovery := startCluster(t, 2)
			client := connectForFollowUp(t, discovery, true)
			primary := client.ownerNames(nil, []byte(key))[0]
			earlier := client.beginWrite(nil, []byte(key))
			earlier.settle(true)
			defer earlier.end()
			nodes[primary].goSilentAfterHandshake()
			wait := inBackground(t, func() error { return later.write(client) })
			waitFor(t, func() bool { return nodes[primary].silentHeld.Load() >= 1 }, "the call to reach the primary")
			nodes[primary].dropConnections()
			if err := wait(); !errors.Is(err, ErrConnectionLost) {
				t.Fatalf("err = %v, want ErrConnectionLost", err)
			}
			if earlier.legTo(primary)() {
				t.Fatal("the older leg was sent to a node that may have applied the later call")
			}
		})
	}
}
