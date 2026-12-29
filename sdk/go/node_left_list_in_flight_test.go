package nanocached

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

type departingNode struct {
	*scriptedNode
	answer            string
	answerWrongNode   chan struct{}
	closedByTheClient chan struct{}
}

func startDepartingNode(t *testing.T, heldFrames int) *departingNode {
	t.Helper()
	return startDepartingNodeAnswering(t, heldFrames, "W\n")
}

func startDepartingNodeAnswering(t *testing.T, heldFrames int, answer string) *departingNode {
	t.Helper()
	node := &departingNode{answer: answer, answerWrongNode: make(chan struct{}), closedByTheClient: make(chan struct{})}
	node.scriptedNode = startScriptedNode(t, func(index int, conn net.Conn, next func() (scriptedFrame, bool)) {
		if index != 0 {
			return
		}
		defer close(node.closedByTheClient)
		for range heldFrames {
			if _, ok := next(); !ok {
				return
			}
		}
		go func() {
			<-node.answerWrongNode
			for range heldFrames {
				_, _ = conn.Write([]byte(node.answer))
			}
		}()
		next()
	})
	t.Cleanup(func() {
		select {
		case <-node.answerWrongNode:
		default:
			close(node.answerWrongNode)
		}
	})
	return node
}

func (n *departingNode) waitUntilClosedByTheClient(t *testing.T) {
	t.Helper()
	select {
	case <-n.closedByTheClient:
	case <-time.After(5 * time.Second):
		t.Fatal("the client never closed the connection of the node that left")
	}
}

func (n *departingNode) stillOpen() bool {
	select {
	case <-n.closedByTheClient:
		return false
	case <-time.After(100 * time.Millisecond):
		return true
	}
}

type incrOutcome struct {
	value int64
	err   error
}

func incrInBackground(client *Client, key string) chan incrOutcome {
	done := make(chan incrOutcome, 1)
	go func() {
		value, _, err := client.Incr(key, 1)
		done <- incrOutcome{value, err}
	}()
	return done
}

func awaitIncr(t *testing.T, done chan incrOutcome) incrOutcome {
	t.Helper()
	select {
	case outcome := <-done:
		return outcome
	case <-time.After(5 * time.Second):
		t.Fatal("Incr never returned")
		return incrOutcome{}
	}
}

func clusterWhoseOnlyNodeLeaves(t *testing.T, heldFrames int) (*Client, *departingNode, *mockNode, func()) {
	t.Helper()
	return clusterWhoseOnlyNodeIs(t, startDepartingNode(t, heldFrames))
}

func clusterWhoseOnlyNodeIs(t *testing.T, departing *departingNode) (*Client, *departingNode, *mockNode, func()) {
	t.Helper()
	successor := startMockNode(t, nil)
	discovery := startMockDiscovery(t, []discoveredNode{{Name: testNames[0], Address: departing.address()}}, 1)
	client, err := Connect(Config{Addresses: []Address{addr(discovery.address())}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !client.IsClosed() {
			client.Close()
		}
	})
	time.Sleep(forcedRefreshMinInterval + 50*time.Millisecond)
	successor.store.Store(storeKey{"", "ctr"}, []byte("41"))
	refreshOntoTheSuccessor := func() {
		discovery.setNodes([]discoveredNode{{Name: addedName, Address: successor.address()}})
		client.maybeRefresh(true)
	}
	return client, departing, successor, refreshOntoTheSuccessor
}

func TestAnIncrInFlightWhenItsNodeLeavesTheListReadsTheWAndRunsOnTheNewOwner(t *testing.T) {
	client, departing, successor, refreshOntoTheSuccessor := clusterWhoseOnlyNodeLeaves(t, 1)

	incr := incrInBackground(client, "ctr")
	waitFor(t, func() bool { return departing.framesStarting("i ") == 1 }, "the incr to reach the departing node")
	refreshOntoTheSuccessor()
	if !departing.stillOpen() {
		t.Fatal("the refresh closed the connection while the incr was waiting for its reply")
	}
	close(departing.answerWrongNode)

	outcome := awaitIncr(t, incr)
	if outcome.err != nil || outcome.value != 42 {
		t.Fatalf("Incr = %d, %v, want 42, nil", outcome.value, outcome.err)
	}
	if got := departing.framesStarting("i "); got != 1 {
		t.Fatalf("the departing node got %d i frames, want 1", got)
	}
	if got := successor.iRequestsReceived(); got != 1 {
		t.Fatalf("the new owner got %d i frames, want 1", got)
	}
	departing.waitUntilClosedByTheClient(t)
}

func TestAGetAheadOfAnIncrOnANodeThatLeftIsReroutedAtOnceAndTheIncrStillReadsItsW(t *testing.T) {
	client, departing, successor, refreshOntoTheSuccessor := clusterWhoseOnlyNodeLeaves(t, 2)

	get := inBackground(t, func() error {
		_, _, err := client.Get("other")
		return err
	})
	waitFor(t, func() bool { return departing.framesStarting("G ") == 1 }, "the get to reach the departing node")
	incr := incrInBackground(client, "ctr")
	waitFor(t, func() bool { return departing.framesStarting("i ") == 1 }, "the incr to reach the departing node")
	refreshOntoTheSuccessor()

	if err := get(); err != nil {
		t.Fatalf("Get = %v, want it rerouted to the new owner without waiting for the departing node", err)
	}
	select {
	case outcome := <-incr:
		t.Fatalf("Incr returned %d, %v before the departing node answered", outcome.value, outcome.err)
	default:
	}
	close(departing.answerWrongNode)

	outcome := awaitIncr(t, incr)
	if outcome.err != nil || outcome.value != 42 {
		t.Fatalf("Incr = %d, %v, want 42, nil", outcome.value, outcome.err)
	}
	if got := successor.iRequestsReceived(); got != 1 {
		t.Fatalf("the new owner got %d i frames, want 1", got)
	}
	departing.waitUntilClosedByTheClient(t)
}

func TestARefreshClosesTheConnectionOfANodeThatLeftWhenOnlyRepeatableRequestsWait(t *testing.T) {
	client, departing, _, refreshOntoTheSuccessor := clusterWhoseOnlyNodeLeaves(t, 1)

	get := inBackground(t, func() error {
		_, _, err := client.Get("other")
		return err
	})
	waitFor(t, func() bool { return departing.framesStarting("G ") == 1 }, "the get to reach the departing node")
	refreshOntoTheSuccessor()

	departing.waitUntilClosedByTheClient(t)
	if err := get(); err != nil {
		t.Fatalf("Get = %v, want it rerouted to the new owner", err)
	}
}

func TestCloseEndsAnIncrStillWaitingOnANodeThatLeft(t *testing.T) {
	client, departing, successor, refreshOntoTheSuccessor := clusterWhoseOnlyNodeLeaves(t, 1)

	incr := incrInBackground(client, "ctr")
	waitFor(t, func() bool { return departing.framesStarting("i ") == 1 }, "the incr to reach the departing node")
	refreshOntoTheSuccessor()
	client.Close()

	outcome := awaitIncr(t, incr)
	if !errors.Is(outcome.err, ErrConnectionLost) || errors.Is(outcome.err, errRequestNotSent) {
		t.Fatalf("Incr = %v, want ErrConnectionLost for a request that was sent", outcome.err)
	}
	if got := successor.iRequestsReceived(); got != 0 {
		t.Fatalf("the new owner got %d i frames, want 0", got)
	}
	departing.waitUntilClosedByTheClient(t)
}

func TestAnIncrOnANodeThatLeftAndNeverAnswersEndsAtTheRequestTimeout(t *testing.T) {
	previous := requestTimeout
	requestTimeout = 300 * time.Millisecond
	t.Cleanup(func() { requestTimeout = previous })
	client, departing, successor, refreshOntoTheSuccessor := clusterWhoseOnlyNodeLeaves(t, 1)

	incr := incrInBackground(client, "ctr")
	waitFor(t, func() bool { return departing.framesStarting("i ") == 1 }, "the incr to reach the departing node")
	refreshOntoTheSuccessor()

	outcome := awaitIncr(t, incr)
	if !errors.Is(outcome.err, ErrConnectionLost) || !errors.Is(outcome.err, errRequestTimedOut) {
		t.Fatalf("Incr = %v, want the request timeout", outcome.err)
	}
	if got := successor.iRequestsReceived(); got != 0 {
		t.Fatalf("the new owner got %d i frames, want 0", got)
	}
	departing.waitUntilClosedByTheClient(t)
}

func TestAnIncrThatANodeThatLeftAnswersWithAResultStaysOutcomeUnknown(t *testing.T) {
	client, departing, successor, refreshOntoTheSuccessor := clusterWhoseOnlyNodeIs(t, startDepartingNodeAnswering(t, 1, "I 2\n42"))

	incr := incrInBackground(client, "ctr")
	waitFor(t, func() bool { return departing.framesStarting("i ") == 1 }, "the incr to reach the departing node")
	refreshOntoTheSuccessor()
	close(departing.answerWrongNode)

	outcome := awaitIncr(t, incr)
	if !errors.Is(outcome.err, ErrConnectionLost) || errors.Is(outcome.err, errRequestNotSent) {
		t.Fatalf("Incr = %d, %v, want ErrConnectionLost for a request that was sent", outcome.value, outcome.err)
	}
	if got := successor.iRequestsReceived(); got != 0 {
		t.Fatalf("the new owner got %d i frames, want 0", got)
	}
	departing.waitUntilClosedByTheClient(t)
}

func TestARefreshDoesNotKeepTheConnectionOfANodeThatLeftOpenForAReadRepair(t *testing.T) {
	near, far := net.Pipe()
	t.Cleanup(func() { _ = far.Close() })
	go func() { _, _ = io.Copy(io.Discard, far) }()
	conn := newConnection(near, nil, false, nil)

	repair := inBackground(t, func() error {
		_, err := conn.readRepairNS(nil, []byte("k"), []byte("v"))
		return err
	})
	waitFor(t, func() bool {
		conn.mu.Lock()
		defer conn.mu.Unlock()
		return len(conn.pending) == 1
	}, "the repair to be sent")
	conn.closeAfterUnrepeatableReplies()

	if err := repair(); !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("repair = %v, want ErrConnectionLost at the refresh", err)
	}
	if !conn.isClosed() {
		t.Fatal("the connection stayed open for the repair")
	}
}
