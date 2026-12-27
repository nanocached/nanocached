package nanocached

import (
	"errors"
	"slices"
	"sync"
	"time"
)

var errNotAdmitted = errors.New("nanocached: a later write to the key came first")

const maxWaitingFollowUps = 32

type scopedKey struct{ namespace, key string }

type keyWrites struct {
	calls     int
	written   uint64
	undecided []*writeCall
	sentTo    map[string]uint64
}

func (k *keyWrites) markSent(node string, began uint64) {
	if k.sentTo == nil {
		k.sentTo = make(map[string]uint64)
	}
	k.sentTo[node] = max(k.sentTo[node], began)
}

type writeOrder struct {
	mu   sync.Mutex
	last uint64
	keys map[scopedKey]*keyWrites
}

type writeCall struct {
	order   *writeOrder
	keys    []scopedKey
	writes  bool
	holders int
	primary string
	unsure  bool

	began       uint64
	settled     bool
	settledAt   uint64
	settledWait chan struct{}
}

func (c *Client) beginWrite(namespace []byte, keys ...[]byte) *writeCall {
	return c.beginCall(namespace, keys, true)
}

func (c *Client) beginTouch(namespace []byte, ttlSeconds int64, keys ...[]byte) *writeCall {
	return c.beginCall(namespace, keys, ttlSeconds == 0)
}

func (c *Client) beginCall(namespace []byte, keys [][]byte, writes bool) *writeCall {
	if !c.fireAndForgetReplicas {
		return &writeCall{}
	}
	return c.writes.begin(namespace, keys, writes)
}

func (c *Client) beginClear(covers func(namespace string) bool) *writeCall {
	if !c.fireAndForgetReplicas {
		return &writeCall{}
	}
	return c.writes.beginClear(covers)
}

func mayHaveWritten(err error) bool {
	return err != nil && touchFrameMayHaveBeenApplied(err) && !errors.Is(err, ErrWrongNode)
}

func (w *writeCall) tracked(op func(*connection) error) func(*connection) error {
	return func(conn *connection) error {
		err := op(conn)
		if mayHaveWritten(err) {
			w.unsure = true
			w.reached(w.primary)
		}
		return err
	}
}

func (w *writeCall) reached(node string) {
	if w.order == nil || !w.writes {
		return
	}
	w.order.mu.Lock()
	defer w.order.mu.Unlock()
	for _, id := range w.keys {
		w.order.keys[id].markSent(node, w.began)
	}
}

func (o *writeOrder) begin(namespace []byte, keys [][]byte, writes bool) *writeCall {
	call := &writeCall{order: o, keys: make([]scopedKey, len(keys)), writes: writes, holders: 1}
	for i, key := range keys {
		call.keys[i] = scopedKey{string(namespace), string(key)}
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.enter(call)
	return call
}

func (o *writeOrder) beginClear(covers func(namespace string) bool) *writeCall {
	call := &writeCall{order: o, writes: true, holders: 1}
	o.mu.Lock()
	defer o.mu.Unlock()
	for id := range o.keys {
		if covers(id.namespace) {
			call.keys = append(call.keys, id)
		}
	}
	o.enter(call)
	return call
}

func (o *writeOrder) enter(call *writeCall) {
	o.last++
	call.began = o.last
	for _, id := range call.keys {
		entry := o.keys[id]
		if entry == nil {
			entry = &keyWrites{}
			o.keys[id] = entry
		}
		entry.calls++
		if call.writes {
			entry.undecided = append(entry.undecided, call)
		}
	}
}

func (w *writeCall) settle(wrote bool) {
	w.settleEach(func(string) bool { return wrote })
}

func (w *writeCall) settleKeys(written func() map[string]bool) {
	if w.order != nil {
		keys := written()
		w.settleEach(func(key string) bool { return keys[key] })
	}
}

func (w *writeCall) settleEach(wrote func(key string) bool) {
	if w.order == nil {
		return
	}
	w.order.mu.Lock()
	defer w.order.mu.Unlock()
	if w.settled {
		return
	}
	w.settled = true
	w.settledAt = w.order.last
	if w.writes {
		for _, id := range w.keys {
			entry := w.order.keys[id]
			entry.undecided = slices.DeleteFunc(entry.undecided, func(call *writeCall) bool { return call == w })
			if wrote(id.key) {
				entry.written = max(entry.written, w.began)
			}
		}
	}
	if w.settledWait != nil {
		close(w.settledWait)
	}
}

func (w *writeCall) retain() {
	if w.order == nil {
		return
	}
	w.order.mu.Lock()
	defer w.order.mu.Unlock()
	w.holders++
}

func (w *writeCall) end() {
	w.settle(true)
	w.release()
}

func (w *writeCall) release() {
	if w.order == nil {
		return
	}
	w.order.mu.Lock()
	defer w.order.mu.Unlock()
	w.holders--
	if w.holders > 0 {
		return
	}
	for _, id := range w.keys {
		entry := w.order.keys[id]
		entry.calls--
		if entry.calls == 0 {
			delete(w.order.keys, id)
		}
	}
}

func (o *writeOrder) later(w *writeCall, id scopedKey) (written bool, undecided *writeCall) {
	entry := o.keys[id]
	if entry.written > w.settledAt {
		return true, nil
	}
	for _, call := range entry.undecided {
		if call.began > w.settledAt {
			return false, call
		}
	}
	return false, nil
}

func (w *writeCall) sortFollowUp(namespace []byte, keys [][]byte, remaining []int) (ready, blocked []int, wait <-chan struct{}) {
	w.order.mu.Lock()
	defer w.order.mu.Unlock()
	for _, i := range remaining {
		written, undecided := w.order.later(w, scopedKey{string(namespace), string(keys[i])})
		switch {
		case written:
		case undecided == nil:
			ready = append(ready, i)
		default:
			blocked = append(blocked, i)
			if wait == nil {
				if undecided.settledWait == nil {
					undecided.settledWait = make(chan struct{})
				}
				wait = undecided.settledWait
			}
		}
	}
	return ready, blocked, wait
}

func (w *writeCall) admits(node string, namespace []byte, keys [][]byte) func() bool {
	return func() bool {
		w.order.mu.Lock()
		defer w.order.mu.Unlock()
		for _, key := range keys {
			if written, undecided := w.order.later(w, scopedKey{string(namespace), string(key)}); written || undecided != nil {
				return false
			}
		}
		if w.writes {
			for _, key := range keys {
				w.order.keys[scopedKey{string(namespace), string(key)}].markSent(node, w.began)
			}
		}
		return true
	}
}

func (w *writeCall) legTo(node string) func() bool {
	if w.order == nil {
		return nil
	}
	return func() bool { return w.order.sending(w, node, w.keys) }
}

type batchAdmission struct {
	check     func(keys [][]byte) bool
	overtaken func(key []byte) bool
}

func (w *writeCall) batchLegTo(node string, namespace []byte) batchAdmission {
	if w.order == nil {
		return batchAdmission{}
	}
	return batchAdmission{
		check: func(keys [][]byte) bool {
			sent := make([]scopedKey, len(keys))
			for i, key := range keys {
				sent[i] = scopedKey{string(namespace), string(key)}
			}
			return w.order.sending(w, node, sent)
		},
		overtaken: func(key []byte) bool {
			w.order.mu.Lock()
			defer w.order.mu.Unlock()
			return w.order.overtaken(w, node, scopedKey{string(namespace), string(key)})
		},
	}
}

func (o *writeOrder) sending(w *writeCall, node string, keys []scopedKey) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, id := range keys {
		if o.overtaken(w, node, id) {
			return false
		}
	}
	if w.writes {
		for _, id := range keys {
			o.keys[id].markSent(node, w.began)
		}
	}
	return true
}

func (o *writeOrder) overtaken(w *writeCall, node string, id scopedKey) bool {
	return w.settled && o.keys[id].sentTo[node] > w.settledAt
}

func followUpAdmission(admit func() bool) batchAdmission {
	if admit == nil {
		return batchAdmission{}
	}
	return batchAdmission{check: func([][]byte) bool { return admit() }}
}

func (a batchAdmission) admits(keys [][]byte) func() bool {
	if a.check == nil {
		return nil
	}
	return func() bool { return a.check(keys) }
}

func (a batchAdmission) withoutOvertaken(keys [][]byte, start, end int, entries []multiEntry) []int {
	positions := make([]int, 0, end-start)
	for i := start; i < end; i++ {
		if a.overtaken != nil && a.overtaken(keys[i]) {
			entries[i] = multiEntry{ok: true}
		} else {
			positions = append(positions, i)
		}
	}
	return positions
}

func (a batchAdmission) anyOvertaken(keys [][]byte) bool {
	return a.overtaken != nil && slices.ContainsFunc(keys, a.overtaken)
}

func pick(items [][]byte, positions []int) [][]byte {
	picked := make([][]byte, len(positions))
	for i, position := range positions {
		picked[i] = items[position]
	}
	return picked
}

type backgroundSlot struct {
	c       *Client
	mu      sync.Mutex
	parked  bool
	waiting bool
}

func (s *backgroundSlot) park() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.parked {
		s.parked = true
		<-s.c.backgroundReplicaSem
		select {
		case s.c.waitingFollowUpSem <- struct{}{}:
			s.waiting = true
		default:
		}
	}
	return s.waiting
}

func (s *backgroundSlot) free() {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case !s.parked:
		<-s.c.backgroundReplicaSem
	case s.waiting:
		<-s.c.waitingFollowUpSem
	}
}

func (c *Client) followUp(call *writeCall, slot *backgroundSlot, node string, namespace []byte, keys [][]byte, send func(indices []int, admit func() bool) (notAdmitted []int)) {
	remaining := make([]int, len(keys))
	for i := range remaining {
		remaining[i] = i
	}
	if call.order == nil {
		send(remaining, nil)
		return
	}
	noWait := make(chan struct{})
	close(noWait)
	giveUp := time.NewTimer(requestTimeout)
	defer giveUp.Stop()
	for {
		ready, blocked, wait := call.sortFollowUp(namespace, keys, remaining)
		remaining = blocked
		if len(ready) > 0 {
			readyKeys := make([][]byte, len(ready))
			for i, index := range ready {
				readyKeys[i] = keys[index]
			}
			remaining = append(remaining, send(ready, call.admits(node, namespace, readyKeys))...)
		}
		if len(remaining) == 0 {
			return
		}
		if len(ready) > 0 {
			wait = noWait
		} else if slot == nil || !slot.park() {
			c.stats.replicaWriteFailures.Add(uint64(len(remaining)))
			return
		}
		select {
		case <-wait:
		case <-c.closing:
			return
		case <-giveUp.C:
			c.stats.replicaWriteFailures.Add(uint64(len(remaining)))
			return
		}
	}
}
