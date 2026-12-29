package nanocached

import (
	"errors"
	"reflect"
	"testing"
	"time"
)

type refusingPrimaryCluster struct {
	client           *Client
	discovery        *mockDiscovery
	primary, replica *mockNode
}

const refusedKey = "k"

func startRefusingPrimaryCluster(t *testing.T, hedgeAfter time.Duration) refusingPrimaryCluster {
	t.Helper()
	nodes, discovery := startCluster(t, 2)
	client, err := Connect(Config{
		Addresses:      []Address{addr(discovery.address())},
		ReadHedgeAfter: hedgeAfter,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !client.IsClosed() {
			client.Close()
		}
	})
	if err := client.Set(refusedKey, "v", 0); err != nil {
		t.Fatal(err)
	}
	owners := ownersOf(refusedKey)
	c := refusingPrimaryCluster{client, discovery, nodes[owners[0]], nodes[owners[1]]}
	c.primary.multiWrongNodeKey.Store(refusedKey)
	c.replica.multiWrongNodeKey.Store(refusedKey)
	time.Sleep(forcedRefreshMinInterval + 50*time.Millisecond)
	return c
}

func forEachReadPath(t *testing.T, test func(t *testing.T, c refusingPrimaryCluster)) {
	for name, hedgeAfter := range map[string]time.Duration{"plain": 0, "hedged": 10 * time.Second} {
		t.Run(name, func(t *testing.T) { test(t, startRefusingPrimaryCluster(t, hedgeAfter)) })
	}
}

func TestAGetReadsTheReplicaWhenThePrimaryStillAnswersWAfterTheRefresh(t *testing.T) {
	forEachReadPath(t, func(t *testing.T, c refusingPrimaryCluster) {
		c.primary.wrongNodeLeft.Store(2)
		lists := c.discovery.lCount.Load()

		value, ok, err := c.client.Get(refusedKey)

		if err != nil || !ok || value != "v" {
			t.Fatalf("Get = %q, %v, %v, want the replica's value", value, ok, err)
		}
		if got := c.discovery.lCount.Load() - lists; got != 1 {
			t.Fatalf("node list fetched %d times, want 1", got)
		}
		if p, r := c.primary.getCount.Load(), c.replica.getCount.Load(); p != 2 || r != 1 {
			t.Fatalf("primary got %d reads and the replica %d, want 2 and 1", p, r)
		}
	})
}

func TestAGetFailsAsWrongNodeWhenEveryOwnerAnswersW(t *testing.T) {
	forEachReadPath(t, func(t *testing.T, c refusingPrimaryCluster) {
		c.primary.wrongNodeLeft.Store(2)
		c.replica.wrongNodeLeft.Store(1)

		if _, _, err := c.client.Get(refusedKey); !errors.Is(err, ErrWrongNode) {
			t.Fatalf("Get err = %v, want ErrWrongNode", err)
		}
	})
}

func TestAGetFailsAsWrongNodeWhenThePrimaryAnswersWAndTheReplicaIsUnreachable(t *testing.T) {
	forEachReadPath(t, func(t *testing.T, c refusingPrimaryCluster) {
		c.primary.wrongNodeLeft.Store(2)
		c.replica.close()

		if _, _, err := c.client.Get(refusedKey); !errors.Is(err, ErrWrongNode) {
			t.Fatalf("Get err = %v, want ErrWrongNode", err)
		}
	})
}

func TestAReadEndedByCloseFailsAsClosedAfterThePrimaryAnsweredW(t *testing.T) {
	t.Run("Get", func(t *testing.T) {
		assertCloseEndsReadAsClosed(t, func(c *Client) error {
			_, _, err := c.Get(refusedKey)
			return err
		})
	})
	t.Run("GetMany", func(t *testing.T) {
		assertCloseEndsReadAsClosed(t, func(c *Client) error {
			_, err := c.GetMany([]string{refusedKey})
			return err
		})
	})
}

func assertCloseEndsReadAsClosed(t *testing.T, read func(*Client) error) {
	t.Helper()
	c := startRefusingPrimaryCluster(t, 0)
	c.primary.wrongNodeLeft.Store(2)
	c.primary.multiWrongNodeLeft.Store(2)
	c.replica.delayGets(2 * time.Second)
	result := make(chan error, 1)
	go func() { result <- read(c.client) }()
	for deadline := time.Now().Add(5 * time.Second); c.replica.getCount.Load()+c.replica.mCount.Load() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the replica was never asked")
		}
	}

	c.client.Close()

	if err := <-result; !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v, want ErrClosed", err)
	}
}

func TestGetManyReadsTheReplicaWhenThePrimaryStillAnswersWAfterTheRefresh(t *testing.T) {
	c := startRefusingPrimaryCluster(t, 0)
	other := "other"
	for ownersOf(other)[0] == ownersOf(refusedKey)[0] {
		other += "x"
	}
	if err := c.client.Set(other, "o", 0); err != nil {
		t.Fatal(err)
	}
	c.primary.multiWrongNodeLeft.Store(2)

	values, err := c.client.GetMany([]string{refusedKey, other})

	if want := map[string]string{refusedKey: "v", other: "o"}; err != nil || !reflect.DeepEqual(values, want) {
		t.Fatalf("GetMany = %v, %v, want %v", values, err, want)
	}
}

func TestGetManyFailsAsWrongNodeWhenEveryOwnerAnswersW(t *testing.T) {
	c := startRefusingPrimaryCluster(t, 0)
	c.primary.multiWrongNodeLeft.Store(2)
	c.replica.multiWrongNodeLeft.Store(1)

	if values, err := c.client.GetMany([]string{refusedKey}); !errors.Is(err, ErrWrongNode) || len(values) != 0 {
		t.Fatalf("GetMany = %v, %v, want no value and ErrWrongNode", values, err)
	}
}

func TestGetManyFailsAsWrongNodeWhenThePrimaryAnswersWAndTheReplicaIsUnreachable(t *testing.T) {
	c := startRefusingPrimaryCluster(t, 0)
	c.primary.multiWrongNodeLeft.Store(2)
	c.replica.close()

	if values, err := c.client.GetMany([]string{refusedKey}); !errors.Is(err, ErrWrongNode) || len(values) != 0 {
		t.Fatalf("GetMany = %v, %v, want no value and ErrWrongNode", values, err)
	}
}
