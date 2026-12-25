package nanocached

import (
	"errors"
	"net"
	"testing"
	"time"
)

func TestAFollowUpIsHeldOrDroppedByWhatLaterCallsDid(t *testing.T) {
	k := [][]byte{[]byte("k")}
	set := func(o *writeOrder) *writeCall { return o.begin(nil, k, true) }
	const sent, held, dropped = "sent", "held", "dropped"
	for _, round := range []struct {
		name  string
		begin func(o *writeOrder) *writeCall
		first bool
		state string
		wrote bool
		after string
	}{
		{name: "write", begin: set, state: held, wrote: true, after: dropped},
		{name: "write that wrote nothing", begin: set, state: held, wrote: false, after: sent},
		{name: "write that began before the earlier one was answered", begin: set, first: true, state: sent, wrote: true, after: sent},
		{name: "touch that keeps the key", begin: func(o *writeOrder) *writeCall { return o.begin(nil, k, false) }, state: sent, wrote: true, after: sent},
		{name: "other key", begin: func(o *writeOrder) *writeCall { return o.begin(nil, [][]byte{[]byte("x")}, true) }, state: sent, wrote: true, after: sent},
		{name: "same key of another namespace", begin: func(o *writeOrder) *writeCall { return o.begin([]byte("ns"), k, true) }, state: sent, wrote: true, after: sent},
		{name: "clear", begin: func(o *writeOrder) *writeCall { return o.beginClear(func(ns string) bool { return ns == "" }) }, state: held, wrote: true, after: dropped},
		{name: "clear of another namespace", begin: func(o *writeOrder) *writeCall { return o.beginClear(func(ns string) bool { return ns == "ns" }) }, state: sent, wrote: true, after: sent},
	} {
		t.Run(round.name, func(t *testing.T) {
			order := &writeOrder{keys: map[scopedKey]*keyWrites{}}
			earlier := set(order)
			var later *writeCall
			if round.first {
				later = round.begin(order)
				earlier.settle(true)
			} else {
				earlier.settle(true)
				later = round.begin(order)
			}
			state := func() (string, <-chan struct{}) {
				ready, blocked, wait := earlier.sortFollowUp(nil, k, []int{0})
				if admitted := earlier.admits("a", nil, k)(); admitted != (len(ready) == 1) {
					t.Fatalf("admitted = %v with %d keys ready", admitted, len(ready))
				}
				switch {
				case len(ready) == 1:
					return sent, nil
				case len(blocked) == 1:
					return held, wait
				}
				return dropped, nil
			}
			got, wait := state()
			if got != round.state {
				t.Fatalf("while the later call runs the follow-up is %s, want %s", got, round.state)
			}
			later.settle(round.wrote)
			if wait != nil {
				select {
				case <-wait:
				case <-time.After(time.Second):
					t.Fatal("the follow-up was not woken when the later call was answered")
				}
			}
			if got, _ := state(); got != round.after {
				t.Fatalf("once the later call is answered the follow-up is %s, want %s", got, round.after)
			}
			later.end()
			earlier.end()
			if len(order.keys) != 0 {
				t.Fatalf("%d keys are still tracked with no call left", len(order.keys))
			}
		})
	}
}

func TestABackgroundLegThatEndsFirstDoesNotDecideItsCall(t *testing.T) {
	k := [][]byte{[]byte("k")}
	order := &writeOrder{keys: map[scopedKey]*keyWrites{}}
	earlier := order.begin(nil, k, true)
	earlier.settle(true)
	later := order.begin(nil, k, true)
	later.retain()
	later.release()
	if ready, blocked, _ := earlier.sortFollowUp(nil, k, []int{0}); len(ready) != 0 || len(blocked) != 1 {
		t.Fatalf("ready = %v, blocked = %v before the later call was answered, want it to hold the follow-up", ready, blocked)
	}
	later.settle(false)
	if !earlier.admits("a", nil, k)() {
		t.Fatal("the follow-up is not admitted although the later call wrote nothing")
	}
	later.end()
	earlier.end()
	if len(order.keys) != 0 {
		t.Fatalf("%d keys are still tracked with no call left", len(order.keys))
	}
}

func TestACallIsUnsureOnceAnAttemptMayHaveReachedThePrimary(t *testing.T) {
	lost := connectionLost("reply lost", nil)
	unsent := notSent(connectionLost("connection is closed", nil))
	for _, round := range []struct {
		name     string
		attempts []error
		want     bool
	}{
		{"answered", []error{nil}, false},
		{"never sent", []error{unsent, unsent}, false},
		{"wrong node", []error{ErrWrongNode}, false},
		{"reply lost", []error{lost}, true},
		{"reply lost, then never sent", []error{lost, unsent}, true},
	} {
		t.Run(round.name, func(t *testing.T) {
			call := &writeCall{}
			for _, err := range round.attempts {
				_ = call.tracked(func(*connection) error { return err })(nil)
			}
			if call.unsure != round.want {
				t.Fatalf("unsure = %v, want %v", call.unsure, round.want)
			}
		})
	}
}

func TestABatchedSetRemembersALostReplyWhateverTheResendAnswers(t *testing.T) {
	for reply, wantLost := range map[string]bool{"O 1 W\n": true, "O 1 S\n": false} {
		t.Run(reply, func(t *testing.T) {
			node := startScriptedNode(t, func(index int, conn net.Conn, next func() (scriptedFrame, bool)) {
				if _, ok := next(); !ok || index == 0 {
					return
				}
				_, _ = conn.Write([]byte(reply))
				next()
			})
			client, err := Connect(Config{Addresses: []Address{addr(node.address())}})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(client.Close)
			entries, err := client.multiSetChunked("", nil, [][]byte{[]byte("k")}, [][]byte{[]byte("v")}, -1, batchAdmission{})
			if err != nil || node.framesStarting("o ") != 2 {
				t.Fatalf("err = %v after %d frames, want an answer to the second", err, node.framesStarting("o "))
			}
			if entries[0].lost != wantLost {
				t.Fatalf("lost = %v, want %v", entries[0].lost, wantLost)
			}
		})
	}
}

func TestARequestThatIsNotAdmittedIsNotSentAndLeavesTheConnectionOpen(t *testing.T) {
	node := startMockNode(t, nil)
	client, err := Connect(Config{Addresses: []Address{addr(node.address())}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	conn, err := client.slotConnection("")
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.setNS(nil, []byte("k"), []byte("old"), -1, func() bool { return false }); !errors.Is(err, errNotAdmitted) {
		t.Fatalf("err = %v, want errNotAdmitted", err)
	}
	if err := conn.setNS(nil, []byte("k"), []byte("new"), -1); err != nil {
		t.Fatal(err)
	}
	if got := node.sCount.Load(); got != 1 {
		t.Fatalf("the node received %d sets, want only the admitted one", got)
	}
}
