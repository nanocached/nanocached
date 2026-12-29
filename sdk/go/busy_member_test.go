package nanocached

import (
	"errors"
	"strings"
	"testing"
)

func startBusyDiscovery(t *testing.T) *mockDiscovery {
	t.Helper()
	busy := startMockDiscovery(t, nil, 2)
	busy.setWarming(true)
	return busy
}

func TestAWriteToAMemberWhoseAddressNowBelongsToABusyDiscoveryServerIsRerouted(t *testing.T) {
	departed, remaining := testNames[0], testNames[1]
	writes := map[string]func(c *Client, key string) error{
		"Set":         func(c *Client, key string) error { return c.Set(key, "v", 0) },
		"Delete":      func(c *Client, key string) error { _, err := c.Delete(key); return err },
		"Incr":        func(c *Client, key string) error { _, _, err := c.Incr(key, 1); return err },
		"Touch":       func(c *Client, key string) error { _, err := c.Touch(key, 60); return err },
		"PutIfAbsent": func(c *Client, key string) error { _, err := c.PutIfAbsent(key, []byte("v"), 0); return err },
	}
	for name, write := range writes {
		t.Run(name, func(t *testing.T) {
			busy := startBusyDiscovery(t)
			healthy := startMockNode(t, nil)
			discovery := startMockDiscovery(t, []discoveredNode{
				{Name: departed, Address: busy.address()},
				{Name: remaining, Address: healthy.address()},
			}, 2)
			client, err := Connect(Config{Addresses: []Address{addr(discovery.address())}})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			discovery.setNodes([]discoveredNode{{Name: remaining, Address: healthy.address()}})
			refreshes := discovery.lCount.Load()

			if err := write(client, keyWithPrimary(t, departed)); err != nil {
				t.Fatalf("%s = %v, want it rerouted to the remaining owner", name, err)
			}
			if got := discovery.lCount.Load() - refreshes; got != 1 {
				t.Errorf("node-list refreshes = %d, want 1", got)
			}
		})
	}
}

func TestRedialingAnAddressThatNowBelongsToABusyDiscoveryServerIsALostConnectionThatWasNeverUsed(t *testing.T) {
	_, discovery := startCluster(t, 2)
	client, err := Connect(Config{Addresses: []Address{addr(discovery.address())}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	busy := startBusyDiscovery(t)

	_, err = client.openNodeConnection(busy.address())

	if !errors.Is(err, ErrConnectionLost) || !errors.Is(err, errRequestNotSent) {
		t.Fatalf("openNodeConnection = %v, want ErrConnectionLost marked not sent", err)
	}
	if errors.Is(err, ErrDiscoveryBusy) {
		t.Errorf("openNodeConnection = %v, still matches ErrDiscoveryBusy", err)
	}
	if !strings.Contains(err.Error(), "no longer identifies as a cache node") {
		t.Errorf("error %q does not say the address is no longer a cache node", err)
	}
}

func TestConnectReportsBusyWhenTheOnlyListedNodeIsABusyDiscoveryServer(t *testing.T) {
	busy := startBusyDiscovery(t)
	discovery := startMockDiscovery(t, []discoveredNode{{Name: testNames[0], Address: busy.address()}}, 1)

	client, err := Connect(Config{Addresses: []Address{addr(discovery.address())}})

	if err == nil {
		client.Close()
		t.Fatal("Connect succeeded, want ErrDiscoveryBusy")
	}
	if !errors.Is(err, ErrDiscoveryBusy) {
		t.Fatalf("Connect = %v, want ErrDiscoveryBusy", err)
	}
}
