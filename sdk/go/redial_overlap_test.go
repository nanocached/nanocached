package nanocached

import (
	"bufio"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type gatedNode struct {
	listener net.Listener
	hold     atomic.Bool
	held     atomic.Int32
	open     atomic.Int32
	release  chan struct{}
}

func startGatedNode(t *testing.T) *gatedNode {
	t.Helper()
	node := &gatedNode{listener: listenLoopback(t), release: make(chan struct{})}
	t.Cleanup(func() { _ = node.listener.Close() })
	go func() {
		for {
			conn, err := node.listener.Accept()
			if err != nil {
				return
			}
			go node.serve(conn)
		}
	}()
	return node
}

func (n *gatedNode) serve(conn net.Conn) {
	n.open.Add(1)
	defer n.open.Add(-1)
	defer conn.Close()
	reader := bufio.NewReader(conn)
	header, err := reader.ReadString('\n')
	if err != nil {
		return
	}
	mustRead(reader, atoiOrPanic(strings.Fields(header)[1]))
	if n.hold.Load() {
		n.held.Add(1)
		<-n.release
	}
	reply := "On\n"
	for {
		if _, err := conn.Write([]byte(reply)); err != nil {
			return
		}
		header, err := reader.ReadString('\n')
		if err != nil {
			return
		}
		mustRead(reader, atoiOrPanic(strings.Fields(header)[1]))
		reply = "N\n"
	}
}

func TestCloseLeavesNoConnectionWhenANodeLeftAndReturnedDuringARedial(t *testing.T) {
	const flapping, steady = "n-one", "n-two"
	node, other := startGatedNode(t), startMockNode(t, nil)
	both := []discoveredNode{
		{Name: flapping, Address: node.listener.Addr().String()},
		{Name: steady, Address: other.address()},
	}
	discovery := startMockDiscovery(t, both, 1)
	client, err := Connect(Config{Addresses: []Address{addr(discovery.address())}})
	if err != nil {
		t.Fatal(err)
	}
	ring := newHashRing([]string{flapping, steady})
	key := "k"
	for ring.Owners([]byte(key), 1)[0] != flapping {
		key += "k"
	}

	node.hold.Store(true)
	if _, connection, err := client.snapshotSlot(flapping); err != nil {
		t.Fatal(err)
	} else {
		connection.close()
	}
	results := make(chan error, 2)
	get := func() {
		_, _, err := client.Get(key)
		results <- err
	}

	go get()
	waitFor(t, func() bool { return node.held.Load() == 1 }, "the first redial")
	for _, listed := range [][]discoveredNode{both[1:], both} {
		time.Sleep(forcedRefreshMinInterval + 50*time.Millisecond)
		discovery.setNodes(listed)
		client.maybeRefresh(true)
	}
	go get()
	waitFor(t, func() bool { return node.held.Load() == 2 }, "the second redial")
	close(node.release)
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}

	waitFor(t, func() bool { return node.open.Load() == 1 }, "one connection to stay open")
	client.Close()
	waitFor(t, func() bool { return node.open.Load() == 0 }, "every connection to close")
}
