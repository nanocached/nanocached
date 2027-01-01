# Changelog

All notable changes to the nanocached server (the `nanocached-node`,
`nanocached-proxy` and `nanocached-discovery` binaries and their container
images) are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
the `server/vX.Y.Z` tags. SDK and adapter changes are in their own
changelogs.

From 0.4.4 on, every minor or major release ships the server, the six SDKs and
the seven framework adapters at one version, whether or not a component
changed; a patch release may ship only some of them, an SDK always together
with its language's adapters.

## [Unreleased]

## [0.8.0] - 2027-01-01

### Added

- `nanocached-node`, `nanocached-discovery`, `nanocached-proxy`: a counter of
  the log lines the process dropped because standard output or standard
  error did not take them, on `/metrics` as
  `nanocached_node_log_lines_dropped_total`,
  `nanocached_discovery_log_lines_dropped_total` and
  `nanocached_proxy_log_lines_dropped_total`. A server whose log pipe has
  lost its reader goes on serving without its log lines; a counter above 0
  is the sign of it. Both streams are counted together, and lines the log
  rate limits hold back are not counted. (#2690)

### Changed

- TLS (all three binaries): rustls now uses the aws-lc-rs crypto provider
  instead of ring, which rustls deprecated for lacking post-quantum key
  exchange. A handshake now prefers the hybrid X25519MLKEM768 key exchange
  and falls back to X25519, SECP384R1 or SECP256R1 when the peer does not
  offer it, so existing clients keep connecting. Building from source now
  compiles aws-lc's C code.

- `nanocached-node`: a decommissioning node no longer takes and forwards
  client writes after its leave. A write it forwarded to a new owner could
  land there after a newer write a client with the post-leave node list had
  made directly, and replace it (every such key, in a simulated run). Once
  the handoff is done the node now holds new client writes (unanswered, for
  at most 2 s) until the ones it already took have reached the new owners,
  sends the leave, and from then on answers every key request `W`, so a
  client with the older list refreshes and writes the new owners itself. A
  clear it receives after the leave is applied but no longer forwarded. If
  the writes do not drain in time, or the leave is slow to be acknowledged,
  the held writes are let through and forwarded until the leave is out, as
  before; if no discovery replica acknowledges the leave, or one that took the
  connection does not acknowledge it while another does, for the rest of the
  budget (a replica that cannot be reached at all is not waited for). (#2344)
  A client whose SDK drops a replica leg's `W` (SDKs up to 0.7.0)
  does not reach the new owner of a key the leaving node held as a
  replica; upgrade the SDKs before relying on it. (#2289)

- `nanocached-node`: a join's forwarding window is fenced the same way. A
  write an old owner forwarded to the joiner could land after a newer write
  that a client with the new node list had made there directly, and replace
  it; an owner that stays one kept forwarding for the whole window (a minute
  or more), so a replica's copy of a counter rewound the joiner's newer
  count; and right after the promotion the old primary and the joiner could
  both win one compare-and-set. A promoted joiner now holds client writes
  (unanswered, for at most 2 s) and asks every member to close its window
  for it with a new node-to-node frame `K`. Each member confirms the join from
  discovery's published list, so it answers `W` for the keys it gave up; it
  waits for the writes already past it and sends what it had queued for the
  joiner, then answers. After a join is confirmed a member forwards no client
  write to the joiner, unless the join displaced no owner (a ring of fewer
  than R nodes before it), where the forward is the only way a client with the
  older list reaches the joiner. A member that does not answer in time, or
  runs an earlier version (it answers `K` with an error), is not waited for:
  joins are fenced only against members already upgraded. The SDK caveat
  above applies to the owner a join displaces. (#2289) A member whose wait for
  those writes ran out of time no longer lets a later join's `K` skip them:
  the next wait first waits for the writes the timed-out one gave up on.
  (#2344)

- `nanocached-proxy`: a replica leg of a write that a node answered `W` (it no
  longer owns the key by its own view of the membership) was only logged and
  counted, so an owner the current roster names could be left without the
  write until the next one. Before answering the client, the proxy now forces
  one roster refresh and sends the same write to every owner of the refreshed
  roster it has not sent it to: `S`/`D`, `t`, the replicated result of `i`,
  `k` and `x`, the other owners' delete or expiring touch after a primary
  that failed, and each key of `o` and `y` (grouped per added owner into one
  frame, once the batch's passes are over). Only after the primary has
  answered: a primary `W` or failure re-fans over the refreshed ring, which
  reaches those owners itself. One round; a follow-up leg that fails or is
  refused is logged and counted like any replica leg. (#2308) The follow-up
  of a replica leg that is in the client connection's order (the result of
  `i`, `k` and `x`, a delete, an expiring touch) stays in it: a later request
  on the same connection that writes the key and was already let through
  keeps that key out of the follow-up, which would otherwise land on top of
  it (a deleted key back on an added owner), and a request that comes once
  the follow-up has started waits for its frames. (#2341)

- `ci`: `tools/release-all.sh` takes an optional list of languages after the
  version (`server`, `rust`, `python`, `go`, `java`, `typescript`, `dotnet`)
  and then pushes only those tags, each SDK with its language's adapters. A
  list is accepted only for a patch version (`X.Y.Z` with `Z` above 0); a minor
  or major release names none and ships all fourteen components, as before.
- `nanocached-node`: `/readyz` answers `503` while a node that has just
  joined holds client writes for its join (at most 2 s after its promotion),
  so a rollout gated on readiness moves on only once the new node takes
  writes. `docs/deployment-operations.html` (Upgrading a cluster) describes a
  rolling replacement gated on `/readyz`. (#2289)
- Container images: `:main` and `:sha-<commit>` are now published once a
  night, for the newest commit of `main` with a green CI run, instead of
  after every merge. A commit merged between two nightly runs gets no
  `:sha-<commit>` image unless it is the newest one that night.

### Fixed

- `nanocached-proxy`: a single-key write (`S`, `D`, `t`, `i`, `k`, `x`) whose
  primary cannot be dialed now makes the proxy fetch the node list and retry
  on the primary that list names, as a batch write, `clear` and a `W` answer
  already did. When the node was gone and discovery had dropped it, these
  writes were answered `R` (or `E` and a closed connection for a client
  without the retryable-error capability) until the proxy's next periodic
  refresh, up to 5 s later. While discovery still lists the node the write
  fails as before, but only once that fetch has answered: usually within a
  second, after 5 s when discovery does not answer. Replies pipelined behind
  it on the same connection wait as long. A single-key read (`G`)
  none of whose owners could be reached fetches the list too, and asks the
  owners it names if none of the unreachable ones is among them. A later
  request of the same connection on the key waits until such a write has been
  sent again, so a delete pipelined behind it is still applied after it.
  (#2710)

- `nanocached-discovery`: a node that comes back within an hour of its
  eviction now drops its cache and joins again also when every member that
  went on without it has left, been evicted or been restarted since, for
  example after a rolling replacement. It used to be registered with its old
  cache, because only members still registered counted, so it served values
  overwritten and keys deleted while it was away, although the nodes that
  joined meanwhile held the newer state. Nodes that were all cut off from
  discovery together still keep their caches. (#2707)

- `nanocached-discovery`: a node that comes back within an hour of its
  eviction now drops its cache and joins again also when the surviving
  members each missed a heartbeat around the moment it was evicted (a gap of
  9 s or more that spans the eviction), once such a member has been back in
  contact for the liveness timeout (`--liveness-timeout`, 15 s by default).
  Such a gap used to excuse the member for the whole hour, so the returning
  node was registered with its old cache however long the member had been
  taking its writes, and served values overwritten and keys deleted
  meanwhile. Nodes evicted while the whole fleet was cut off still keep
  their caches when they announce before that time is up. (#2718)

- `nanocached-proxy`: requests that nodes answer `W` at the same time, as after
  a ring change, no longer wait up to 5 s for a node list the proxy already
  has. The proxy took only about 17 of them into each forced refresh, one
  refresh per second; now every request waiting when a refresh starts shares
  it, so a burst is answered in about a second with at most two fetches from
  discovery. If that fetch fails, the proxy tries again a second later while
  requests are still waiting, instead of at its next periodic refresh, by
  which time they had given up. (#2602)

- `nanocached-proxy`: a proxy stopped while it was fetching the node list,
  with no client connected, could exit without deregistering from discovery
  (about one stop in four at that moment), which then went on listing it until
  its liveness timeout. It now always deregisters before it exits. (#2635)

- `nanocached-proxy`: SIGTERM or SIGINT now stops a proxy whose standard
  output is a pipe that nothing reads any more, for example after its log
  collector exited. Writing the line that announces the drain failed before
  the drain was signalled, so the proxy went on serving until it was killed
  and never deregistered from discovery. It now drains, deregisters and exits
  with status 0 as it does with standard output open. (#2615)

- `nanocached-node`, `nanocached-discovery`: SIGTERM or SIGINT no longer ends
  either with a panic and exit status 101 when its standard output is a pipe
  that nothing reads any more. Writing the line that announces the shutdown
  failed before the shutdown was signalled, so the stop sequence did not run
  and a node in a cluster exited without handing off its entries or leaving
  the cluster. Both now stop as they do with standard output open, a node
  after its decommission, and exit with status 0. (#2661)

- `nanocached-node`, `nanocached-discovery`, `nanocached-proxy`: a server
  whose standard output or standard error is a pipe that nothing reads any
  more, for example after its log collector exited, now goes on serving and
  drops the lines it cannot write. Writing a log line to such a pipe ended
  the task that wrote it: a node whose standard output was gone reset every
  client connection without a reply, discovery admitted no node, and with
  standard error gone as well (one pipe for both) the node exited with
  status 101 at its first connection and discovery at the first request it
  refused. None of the three started with standard output closed. (#2690)

- `nanocached-node`: an expiry (a touch with a TTL of 0) of a key no longer
  goes on deleting values clients write to that key afterwards while a node
  leaves before its own join is confirmed. The leaving node and the node
  taking its keys over relayed the expiry to each other without end, because
  a repeated expiry of a key already gone counted as a change; each pass
  deleted the key again on both. A write that follows the expiry at once can
  still be deleted by the expiry's single return. A re-replicated copy whose
  TTL ran out on the way was relayed without end the same way, using CPU but
  losing nothing. (#2603)

- `nanocached-node`: two writes to one key in quick succession no longer leave
  the earlier one in place while a node leaves before its own join is
  confirmed. The leaving node and the node taking its keys over each relayed
  what the other forwarded back to it, so the first value returned after the
  second had been written and replaced it on both nodes, and an expiry or a
  clear returned and removed a write that followed it at once (both nodes
  held the earlier value for 11 of 20 keys, and had lost the write after an
  expiry for 11 of 20, in a test run). A node now sends its name once on each
  forwarding connection it opens to another node (a new cluster-internal
  frame, `I`), and the receiver does not relay a handoff, a forwarded delete
  or a forwarded clear back to the node it came from. A node on an earlier
  version rejects the frame and closes the connection; the sender then
  connects again without it, so nothing fails during a rolling upgrade, and
  between a node that is upgraded and one that is not the earlier behaviour
  remains. (#2637)

- `nanocached-node`: a delete forwarded to a leaving node now reaches the node
  taking its keys over also when the leaving node no longer holds the key, for
  example because it evicted it after handing it over. The leaving node passed
  a forwarded delete on only when it removed a value itself, so the new owner
  went on serving the deleted value until the key's next write or expiry. It
  now passes on the first delete of a key it does not hold and stops only a
  repeat, which it recognizes by the tombstone the first one left. (#2640)

- `nanocached-node`: a node that had been evicted and rejoined no longer
  overwrites newer values on another owner with writes it had queued before.
  After an eviction, the remaining owners mirror client writes to the owner
  that replaces the evicted one; when the node holding such writes was evicted
  too before it could send them, it sent them once it was back. It now drops
  them when it starts over. (#2597)

- `nanocached-node`: the same for writes queued for a node that had just
  joined. A member mirrors client writes to a new node for a while after its
  join (60 s or more). When the member could not reach the new node, was
  evicted after that time had passed, and joined again, it sent the writes it
  still held, and they replaced newer values on the new node (59 of 60 keys,
  in a simulated run) until the next write or expiry. Whatever a node has
  queued for another node is now dropped when it starts over. (#2627)

- `nanocached-discovery`: nodes waiting to join could stay waiting, for hours
  if nothing else joined, when the node first in the queue went away. It took
  a node that registered at the address of a member heard from less than 9 s
  before, as a quickly restarted one does, and that disconnected or left
  within the same second: the queue is held while discovery decides whether
  the member is gone, and only a sweep that had seen the hold started it
  again. The next sweep now starts the queue whenever a held node has gone.

- `nanocached-node`: one slow connection could keep the node busy and delay
  every other client. Lengths may carry leading zeros, so a frame's header can
  be up to 1 MiB long, and the node parsed it again on every read until the
  body was complete, for every command but `m`, `o` and `y`: a client sending
  the body in small pieces behind such a header used a whole core. The header
  is now parsed once. With an auth secret set, only an authenticated client
  could do it. (#2523)

- `nanocached-node`: a client write acknowledged while two nodes join one
  right after the other is no longer lost on either of them. Between the two
  joins, the older members could go on accepting writes for the keys the first
  joiner had taken without forwarding them, because the node list they judged
  by was older than the join; a node now records the list that confirms a join
  before it acts on it, and an older list no longer replaces a newer one. The
  first joiner could also hand the second one a value older than a write still
  on its way to it; it now refuses that handoff (`M` answered `R`, which
  discovery resends) until its own join is over. This usually delays the second
  join by a few seconds, and by up to about 30 s while a member it joined does
  not answer. `nanocached-discovery` counts a join's timeout from the last
  member's acceptance of the handoff, so that delay does not use it up. (#2515)

- `nanocached-node`: a member no longer stops forwarding client writes to a
  joiner while the join is still pending. It stopped 60 s (plus 5 ms for each
  entry it had sent) after its own handoff, but a join lasts longer when
  another member accepts its handoff late or takes long to finish it. A write
  both old owners acknowledged after that was missing on the joiner, which
  served the older value until the key's next write or expiry. The member now
  goes on forwarding for as long as discovery lists the joiner it handed its
  keys to, or does not answer. (#2596)

- `nanocached-node`: a member no longer stops reporting its finished handoff
  to discovery while the join is still pending. It retried a failed report
  for 60 s (plus 5 ms for each entry it had sent) after its own handoff, but
  discovery's timeout for the join can end later, since it counts from the
  last member's acceptance of the handoff and from the largest member. If
  discovery took no report for that long, for example at its connection
  limit, and then accepted the other members' reports, the join was abandoned
  after the timeout although every member had handed its keys over, and the
  joiner had to join again. The member now retries for as long as it forwards
  writes to the joiner. (#2625)

- `nanocached-node`: `/readyz` no longer answers `200` while an evicted node
  is joining again. It did if the node had been handing keys to a joiner when
  it learnt of its eviction: that handoff went on, and its node list counted as
  a membership although the node was empty and answered `W` to every key.
  Readiness now also requires the join to have completed, and the handoff is
  stopped. (#2515)
- `nanocached-node`: a batch write that arrived just before a node learnt of
  its eviction could be stored after the node had dropped its cache to join
  again. The join does not replace a key the node already holds, so a value
  rewritten or deleted elsewhere in the meantime came back. The node now
  answers `W` for such a batch. (#2515)

- `nanocached-node`: when two members left the cluster shortly after each
  other, the re-replication for the first change could start after the one for
  the second, stop it, and finish against the older node list. The copies the
  second change still owed were then never sent, and those keys stayed on one
  copy until the next membership change. Re-replications now start in the
  order the changes were adopted. (#2515)

- `nanocached-node`: while a node joins, a member that is only a replica of a
  key no longer runs an increment or a compare-and-set on it. It did for every
  key the joiner was taking from it, for as long as the handoff lasted, so a
  client with an older node list and one with the current list could both
  increment a counter to the same value, or both win the same compare-and-set.
  It now answers `W`, which makes the client refresh its list. (#2515)

- `nanocached-node`: after an abandoned join, an owner could serve a value
  older than the last write it had acknowledged, until the key's next write.
  A re-replication pass that had read the key before that write could deliver
  its copy after the join had marked the owner's copy as moved away, and the
  owner took a moved copy for a missing one. Abandoning the join then put the
  older value back in service. The owner now refuses such a copy until the
  join is confirmed. (#2473)
- `nanocached-node`: a node could delete a value it had just acknowledged. A
  node that a membership change makes an owner accepts writes as soon as
  discovery publishes the new node list, before it adopts that list itself,
  but the pass that every 30 s removes keys the node does not own judged them
  only by the lists it had adopted. A pass that ran in between removed the
  write, leaving the key one copy short until another owner's re-replication
  or the next write. The pass now also counts every list published in the
  last 120 s, adopted or not. (#2468)
- `nanocached-node`: while a join it had handed off to was not yet
  confirmed, a node answered client requests for every key the joiner
  would own, including keys the node had never owned. A client with an
  older node list could send it a delete for such a key, take its `N` as
  the delete acknowledged, and never send it to the real owner, which kept
  the value. The node now serves only the keys the join took from it and
  answers `W` for the rest. (#2442)
- `nanocached-discovery`: a member that left, was evicted or was replaced
  at its address while a join was pending, after it had finished its own
  handoff (or, when replaced, before it had), did not abandon the join. The
  join was promoted without it, into a ring other than the one the sources
  had marked their copies by, and a source that owned a key again in the
  promoted ring swept its copy once the join was confirmed, leaving the
  key one copy short until its next write. The join is now abandoned and
  the joiner joins the remaining members. (#2441)
- `nanocached-node`: a `clear()` of a namespace taken by an old owner while
  its transfer to a joining node was still running could leave on the
  joiner keys of that namespace written before the clear. The clear was
  replayed on the transfer's connection, while the writes the old owner had
  acknowledged before it were forwarded to the joiner on another, and a
  write that lagged landed after the clear and survived it. The clear is now
  forwarded behind those writes as well. (#2320)
- `nanocached-node`: a joiner whose join was abandoned because discovery
  evicted one of its sources mid-join could still end up serving that
  attempt's copies. The evicted source was not told the join was
  abandoned and went on sending its copies after the joiner had cleared
  them to join again, and the next join's handoff did not replace them:
  keys rewritten while the joiner waited came back at the old value, and
  keys deleted meanwhile came back (about half of the joiner's keys, in a
  simulated run). A joiner that drops an abandoned attempt now joins again
  under a new membership token, and refuses whatever any source of the
  earlier attempt still sends. (#2374)
- `nanocached-node`: a node that discovery had evicted for missed heartbeats
  (a paused process, or one cut off from discovery only), but that had not
  yet learnt of it, went on with the re-replication pass it had started and
  brought back keys that clients had deleted on the remaining owners in the
  meantime (73 of 200 deleted keys, in a simulated run); after learning of
  the eviction and starting over, it could still send the one key the pass
  had read. The pass now stops before any send once the primary discovery
  has acknowledged no heartbeat for 12 s (3 s inside discovery's smallest
  liveness timeout), and is stopped when the node starts over, including a
  pass that was still fetching its node list. Heartbeats now go out at a
  fixed rate, one interval after the previous one was sent rather than
  after its ack, so a slow ack no longer delays the next heartbeat: with
  no ack lost the silence stays under 10 s, and one lost ack does not stop
  the pass as long as the redial and the next ack take under 2 s. A node
  that was only slow to heartbeat, and not evicted, runs the pass again,
  relaying the deletes made meanwhile as the stopped pass did, after the
  primary acknowledges its next heartbeat. A standby replica's
  acknowledgement does not count, as each replica evicts on its own: a pass
  in progress when the primary goes down waits for the primary to return.
  (#2383)
- `nanocached-node`: a decommissioning node that discovery evicted while
  its drain was still handing keys off (a drain longer than the liveness
  timeout, on a node cut off from discovery but not from its peers) went on
  with the drain, whether or not it had learnt of the eviction. The drain's
  copies overwrite, so they brought back keys that clients had deleted on
  the remaining owners and put older values back over newer ones (every
  such key, 65 deleted and 64 rewritten, in a simulated run). The drain now
  pauses before its next copy once the primary discovery has acknowledged
  no heartbeat for 12 s, as the re-replication pass stops, and goes on
  only if a heartbeat sent within 15 s (discovery's shortest liveness
  timeout) of the last acknowledged one is acknowledged. It stops once the
  node learns of the eviction, or once 15 s pass without such an
  acknowledgement: a later one does not count, since a restarted discovery
  has no record of the eviction and registers the node again. Keys it has
  not handed off are left behind as when the drain budget runs out, and
  the survivors' re-replication restores their copies; the leaver's
  summary line says how many were left because of the eviction or the
  silence and how many within the drain budget. Neither that count nor
  the one after a second shutdown signal includes entries deleted or
  expired by then, or entries the drain had no new owner to send to,
  any more. A drain under way while the primary discovery is down
  therefore leaves the rest of its keys behind, about 15 s into the outage,
  and then leaves the cluster as usual. (#2396)
- `nanocached-node`: a pipelining client that stopped reading could hold up
  every other connection's misrouted `get`, `set` and `delete` for up to
  10 s. When one of its requests made the node ask discovery for the
  current node list, that ask was paused while the node tried to write the
  replies queued ahead of it to the full socket, and other connections that
  needed the same ask waited for it instead of for the usual at most 1 s.
  The ask now runs while the replies are written. (#2375)
- `nanocached-node`: during a decommission, a pipelining client that stopped
  reading could make the leaving node forward one of its `set`s or
  `delete`s to the key's new owner up to 10 s after the leave, where it
  replaced a newer value another client had written there since, or
  deleted it. When the write took more than 1 ms to apply, the node wrote
  the replies queued ahead of it to the full socket and queued the forward
  only once that write ended (up to 10 s later), and the leave stopped
  waiting for the forward after at most 2 s. The forward is now queued while
  those replies are written. (#2380)
- `nanocached-node`: a write a decommission waits for (`set`, `delete`,
  `incr`, compare-and-swap, touch, batch set or touch, clear) from a client
  that stopped reading stayed counted as in progress until the node's
  write to the client's socket ended (up to 10 s). The leaving node waited
  up to 2 s for it, holding every other client's writes meanwhile, and then left
  without waiting for its forwards to the new owners to go out; an old
  owner told a joiner its forwarding window was not done yet, and the
  joiner held its own clients' writes until a later ask succeeded. A
  pipelined `set` or `delete` for a key the node checked against
  discovery's node list did the same, before it was applied, when the check
  took more than 1 ms. A write now stops counting as in progress once it is
  applied and its forwards are queued, or once it is refused, without
  waiting for any write to the client's socket. (#2380)
- `nanocached-proxy`: `--drain-timeout` is capped at 604800 seconds (7 days),
  like the node's; a larger value is refused at startup. A huge one was
  accepted and made the proxy panic at SIGTERM, cutting the replies in flight.
  (#2537)

- `nanocached-node`: a compare-and-set or compare-and-delete that did not match
  could leave the node above `--max-memory` (or a namespace above its
  `--namespace-budget`) until the next write, because the digest kept for a
  value of 4 KiB or more was charged without checking the limits. A digest
  that does not fit is no longer kept; the next check of that value computes
  it again. With very long key names the excess could reach nearly the whole
  limit. (#2536)

- `nanocached-proxy`: a client connection that pipelined expiring batch
  touches (`y` with a TTL of 0) of more than 64 keys in one namespace made
  the proxy record every key of each later request in the same namespace
  once per such touch still in flight, in the connection's reader. 255 of
  them in flight followed by one 40,000-key `y` took over a second and 12
  million entries (200,000 keys: about 8 s and 53 million). Each later
  request now visits those touches once and records only the keys they
  carry; the same case takes milliseconds and records nothing. (#2376)
- `nanocached-node`: the maps holding the marks of a join's handed-off keys,
  the digests kept for compare-and-set, and the records of handed-off deletes
  give their memory back when the last item goes. They kept their peak
  allocation, outside `--max-memory`: about 43 MB after a join that marked
  470,000 keys. (#2536)
- `tests/e2e`: the oracle scripts kept the first `--max-examples` examples of
  any kind, so a frequent accepted kind could fill the list before a rare
  failing one, and a failed check named no key. They now keep the first
  `--max-examples` of each kind. (#2323)

- `nanocached-proxy`: a write in flight when a drain starts is routed again if
  its node answers `W`. The proxy stopped refreshing its node list as soon as
  the drain began, so it sent the write to the same nodes once more and then
  failed it, with most of the drain budget left. (#2537)

- `nanocached-proxy`: a write pipelined behind an increment, a
  compare-and-set or a delete on the same key is no longer applied after its
  client has disconnected. When the earlier request was still waiting for its
  primary, the write could reach the replica before the earlier result, which
  then replaced it: the replica kept the older value until the key's next
  write or its expiry. (#2522)

- `nanocached-proxy`: a batched write (`o`, `y`) no longer uses more memory
  than it is charged against `--max-in-flight-bytes`. The proxy kept a copy of
  every owner's address per key, and the charge of 160 bytes per key did not
  grow with the replication factor. The addresses are now stored once per
  batch, and each key is charged 32 (`o`) or 80 (`y`) bytes more per owner, so
  fewer very large batches run at once. (#2537)

- `nanocached-node`, `nanocached-discovery`: more lines that a peer can cause
  at will are now limited to 50 a second per kind, with the rest counted in a
  summary line, so that a flood of them cannot stall the process behind a slow
  log sink. On the node: the warnings about a wrong membership token (`M`,
  `X`, `K`, `U`, `u`, `f`). On discovery: the lines about a join's progress,
  its failures and a node leaving. (#2534)

- `nanocached-discovery`: new names joining through `J` are now paced per
  source, as `P` and `Y` already were: 64 at once and one more every 2 s, with
  an allowance of their own. A peer that joined and left in a loop under new
  names made discovery start and abandon a join each time, sent every member
  an `M` and an `X` for it, and could push real evictions out of the record of
  departed nodes, after which an evicted node came back with its old cache.
  More than 64 nodes started together behind one address now join at one per
  2 s beyond the 64. (#2534)

- `nanocached-discovery`: a join abandoned while a member's last `M` attempt
  was in flight is now cancelled on that member with an `X`, as it already was
  during the earlier attempts. If the abandon's own `X` overtook that `M` and
  its ack was lost, the member started a handoff to a joiner that was gone and
  refused the next join's `M` until that handoff ended, which delayed the
  next join. The same now holds for a send that ends because the member kept
  refusing the `M` after an attempt whose ack was lost. A node that joins again
  after a failed attempt is held until that `X` is acknowledged, as it already
  was for the abandon's own. (#2535)
- `nanocached-node`: a node that discovery had evicted, and that cleared its
  cache to join again, could be promoted with old values. It kept its
  membership token, so while its join waited behind another one it went on
  storing the writes the other nodes still mirrored to its old membership,
  and its own join's handoff did not replace them: keys rewritten after the
  mirroring ended were served at the old value, and keys deleted after it
  came back (7 of 57 and 5 of 54 keys, in a simulated run). It now joins
  again under a new membership token, and refuses those writes. It
  also withdraws its old registration from the standby discoveries, and
  registers there again once it is promoted. (#2598)
- `nanocached-node`: a node evicted after it had completed its handoff to a
  joining node, but before that join was confirmed, could lose copies it was
  given when it joined again. It kept the handoff, and with it the ring of its
  old membership: copies of keys that ring gave to the other node were marked
  dead as they arrived, and deleted once the node saw the other one listed.
  When a member had also left meanwhile, those keys were left with one copy,
  and reads of the ones the node was primary for missed (30 of its 195 keys,
  in a simulated run). It now drops the handoff when it starts over, and stops
  forwarding to the nodes that had joined shortly before the eviction. (#2599)

- Container images: a build of `main` waiting to be published is no longer
  dropped when another CI run finishes, and `:main` now goes to the newest
  commit of `main` with a green CI run, even when a later commit was merged
  meanwhile. Re-running the failed jobs of an older publish can no longer
  move `:main` back. (#2539)
- `ci`: the nightly `hostile-conformance` workflow failed every night after
  `rust-toolchain.toml` moved to a Rust release whose `rust:<version>` image
  Docker Hub had not published for amd64 yet: first the tag was missing, then
  the amd64 runner pulled the 386 image in its place and its 32-bit `rustup`
  panicked. The Rust conformance driver is now built and run in `rust:1`, with
  the pinned toolchain installed by `rustup` in the container, and the build
  names the platform of the image it wants. (#2705)

- `nanocached-node`: a node stopped (SIGTERM) shortly after another member was
  evicted or left could lose entries for good. The keys whose only remaining
  copy it held were still being sent to the owner that took over, and the
  drain neither waited for that nor counted them: it reported `handed off 0`
  and left. It now finishes sending them before it leaves, within
  `--drain-timeout`, also when it learns of the eviction only as the drain
  begins or when an earlier attempt had failed, and logs a `WARN` with the
  number of entries at risk if the budget runs out first. (#2708)

## [0.7.0] - 2026-12-01

### Changed

- `nanocached-node`: the replies to a pipelining client's gets, sets and
  deletes are now written together, up to 64 KiB at a time, instead of
  one write per reply. With 64 connections each pipelining 32 gets,
  throughput went from about 235,000 to about 670,000 keys a second
  (macOS loopback). Replies queued ahead of a frame that waits more than
  1 ms, or of any other kind of frame, are written first. Queued replies
  are charged against `--max-in-flight-bytes` until they are written
  (#2274).

- `nanocached-proxy`: a shared backend connection now writes every frame
  already queued for its node in one write. It used to write each frame
  with two writes of its own (header, body). With 64 clients sending one
  request at a time through the proxy to one node, throughput went from
  about 61,000 to about 102,000 requests a second (macOS loopback). Bodies
  of 16 KiB or more are still written from the client's frame without a
  copy (#2275).

- `nanocached-discovery`: a node or proxy registered from an IPv6
  address is listed (in `L`, `Q`, `T`, the heartbeat ack and `M`) with
  its host in brackets, `[2001:db8::1]:8356`. It used to be written bare,
  `2001:db8::1:8356`, which is not a `host:port` most parsers take. An IPv4
  peer on a dual-stack listener (`::ffff:10.0.0.5`) is now listed as plain
  IPv4, `10.0.0.5:8356`. Nodes and proxies accept both forms, so the
  documented roll-out order still holds. **Clients:** a Python, TypeScript
  or Rust SDK client from an earlier release cannot dial a bracketed
  address (#2150, #2151, #2152). If clients reach nodes or proxies over
  IPv6, upgrade them before discovery. The Go, Java and .NET SDKs take
  either form (#2153).

- `ci`: the four Maven modules (the Java SDK and the `spring`, `jcache` and
  `spring-boot-starter` adapters) are published as one Central Portal
  deployment, from the `sdk/java` tag, instead of one deployment per module.
  Each build collects its signed artifacts into one local repository
  (`tools/maven-central-bundle.gradle`), and
  `tools/central-portal-upload.sh` uploads it once and waits until it
  validates. The Central free tier counts release events (publish
  operations), seven a month, and one version cost four of them. The adapter
  tags no longer publish to Maven (#2077).

- Docs: the accepted-behaviour list in `docs/architecture.html` now
  covers discovery restarted with its clock set back. A member holding a
  finished but unconfirmed handoff for the same joiner refuses the first
  join after the restart, which then waits out one migration timeout. No
  code change: the member cannot tell that join from a stale resend it
  must refuse (#2125).

- Docs: the accepted-behaviour item on increments rewound by a lagging
  forward described one to three lost increments for concurrent callers
  and, for one caller sending four increments about 1 ms apart, one lost
  increment on about a fifth of the counters. A counter incremented in a
  sustained stream loses far more: with 64 increments in flight on one
  counter, a 30,000-increment burst sent 6 s after a join ended at 8,542 to
  16,662 through the proxy and 6,209 to 8,520 through the Rust SDK, every
  increment acknowledged, because each result the old owner forwards back
  rewinds the counter by the increments sent since. The accepted-behaviour list, the proxy ordering section, the
  SDKs page and the protocol page now give that scale (#2047).

- Docs: the proxy ordering section now says that a delete (`D`/`d`) is in
  the connection's order like an expiring touch: a later request on the key
  waits a round trip to the primary, and the delete's reply takes the
  primary's round trip and then the other owners'. The accepted-behaviour
  item on refused over-cap connections now names the proxy too. The HELP of
  `nanocached_proxy_upstream_failures_total` now says it also counts the
  failures answered `R` to a retry-capable client (#2003).

- Docs: the accepted-behaviour list and the SDKs page now say that read
  repair rechecks both owners before writing, and that a read racing a
  delete can still write the deleted value back to the primary for the
  60 s repair TTL when the delete reaches the replica after that recheck
  (#2004).

- Docs: the accepted-behaviour list and the getting-started limits now say
  that the 128 rejected-connection slots of a node and of discovery are
  process-wide: a source keeping 128 rejected connections lingering makes
  other clients being turned away at that moment get a reset instead of `B`.
  Only refused connections are affected. The code comment says the same
  (#1830).
- Docs: the accepted-behaviour list and the operations page now say that a
  proxy's first registration (`Y`) is paced per source like a node's: more
  than 64 proxies behind one NAT address or IPv6 /64 re-register at one per
  2 s after a discovery restart, a refused `Y` closes the connection and the
  proxy sends it again at its next refresh (every 5 s), and `Q` is partial
  meanwhile (#1825).
- Docs: the accepted-behaviour list and the proxy ordering section now say
  that a deferred `m`/`o`/`y` of more than 64 keys is registered for its
  whole namespace, so a later request on the same connection and namespace
  waits for it even for a key it does not carry (an `i` that would have been
  sent at once is deferred), as the price of not keeping an entry per key
  (#1823).
- Docs: the SDKs page said nothing about the limit on an `o` or `y` frame
  (namespace length times the number of keys, at most 64 MiB), and the
  protocol page said the SDKs reach it only with a namespace over 167,772
  bytes. Both now say that the SDKs cap the keys per frame at
  min(400, floor(64 MiB / namespace length)), so a long namespace means more,
  smaller frames and never a refused batch (#1730).

- Docs: the accepted-behaviour list now names a touch forwarded as a `U`
  to a leaving node that only moves the TTL: it is not relayed to the
  node's entrant, since it cannot be told apart from the delayed echo of
  the node's own drain and relaying it would make the loop depend on timing
  (#1719).

- Docs: the accepted-behaviour list now says that a proxied delete whose
  answer was lost after the write, and which is then sent again, answers `N`
  when the first attempt had already removed the key (#1714). A test pins it.
- Docs: the decommission section said an attempt's connect and its send are
  each bounded by 10 s, and that the leave notification adds nothing to the
  budget while also giving it 2 s when the handoff used the budget up. An
  attempt is bounded by the sum of its legs, each limited to 10 s (TCP
  connect, TLS handshake, auth exchange, send): 20 s on a plain connection
  and 40 s with TLS and an auth secret. The leave notification gets what is
  left of the budget, or 2 s past it, on top of the attempt that overran.
  The stop-grace sizing rule is adjusted to match (the budget plus 45 s,
  from the budget plus 30 s, to cover a receiver that stops answering)
  (#1605).

- Docs: the SDKs page listed "transparent reconnect with a single retry" as
  behaviour common to all six SDKs. It now says what each SDK does when a
  request loses its connection: in cluster mode every SDK retries once after
  a node-list refresh; in single-node and proxy mode Go, Rust, Java and .NET
  redial and retry once, while Python (both modes) and TypeScript
  (single-node mode) fail the call and redial on the next one. The Python
  and TypeScript READMEs said the same of every mode and are corrected
  (#1604).

- `nanocached-proxy`: `NANOCACHED_SECRET`, the name the proxy read before
  node, discovery and the docs agreed on `NANOCACHED_AUTH_SECRET`, is no
  longer read. A proxy with only the old name set (and non-empty) now
  exits at start-up with a message naming the new variable, instead of
  accepting it with a deprecation warning; silently reading nothing would
  have started it without authentication. With both set, the new name is
  used and a warning says the old one is ignored. Rename the variable
  before upgrading.

### Fixed

- `nanocached-node`: a node whose migration-complete report (`C`) to
  discovery failed (a dial, TLS or auth error, or no ack within 10 s) only
  logged it, and nothing sent it again. If every other source had
  reported, the join waited out its migration timeout (60 s or more, up
  to 2 h for a large cluster), holding up every join queued behind it,
  and was then abandoned and run again. The node now sends `C` again with
  backoff (0.5 s doubling to 10 s) while that handoff is still pending: not
  cancelled, superseded or confirmed, within its forwarding window, and not
  shutting down. Discovery counts each reporter once, so a repeat after a
  lost ack is harmless (#2254).

- `nanocached-discovery`: a joiner is marked `Joined` before its `R` is
  written. If that `R` was lost (the write failed, or the connection broke
  as it went out), the node was listed in `L` but answered `W` to every key
  request, and its re-sent `J` was rejected as already joined until the
  liveness eviction about 15 s later, while its sources swept the copies
  they had handed it. A `J` for a `Joined` name under the token it
  registered with (the same process) is now answered `R` at once, and the
  connection carries the node's heartbeats from there. A `J` under another
  token is still rejected (#2255).

- `nanocached-node`, `nanocached-discovery`: a joiner whose join was
  abandoned (migration timeout, a source evicted mid-join, or its own
  discovery connection dropping) kept the copies that attempt had handed it
  and simply sent `J` again. The next handoff is put-if-absent, so those
  copies won: once promoted, the node answered the old value for keys
  rewritten in the gap and revived keys deleted in it, often as their
  primary. In a two-node simulation with 200 keys, all 140 keys the joiner
  owned were wrong. A node now marks a `J` it sends after an attempt that
  ended without `R` (`J … G`). If discovery no longer has that attempt, it
  answers `G` (after the abandon's cancels have reached the old sources),
  and the node clears its cache before the plain `J` that stages the new
  handoff. An attempt discovery still holds (it has not seen the old
  connection end yet) carries on with what it handed the node. A node that
  is leaving or draining keeps its cache. A discovery of an earlier version
  rejects the field, and the node then sends plain `J`s as before (#2252).

- `nanocached-node`: a put-if-absent re-replication copy of a key a join
  took, arriving while that join's transfer was being rolled back, was
  marked dead after the rollback had already undone the join's marks. The
  copy then stayed marked with no join left to settle it: no later
  handoff, re-replication or drain sent it, and the sweep could delete it
  on a node that the abandoned join leaves an owner of the key. A mark
  is no longer added once the rollback has begun, and it is queued to the
  cache before the rollback's unmark (#2256).

- `nanocached-node`: when the roster fetch a re-replication pass starts
  with failed or took more than 10 s, the pass was dropped. The WARN said a
  later ring change would retrigger it, but a later pass heals only the
  keys its own change re-ranks, so the owners this change promoted never
  got their copies. The ring change is now kept for the next pass to cover
  as well, from both the eviction trigger and the join-flip trigger
  (#2258).
- `nanocached-node`: a re-replication pass that could not send some keys
  to a promoted owner still counted as complete. A target refused on all
  three attempts (three refused dials take milliseconds) was written off
  for the rest of the pass, and a target with no address or token was
  skipped, so those keys stayed one replica short until a client wrote
  them again. The pass now retries the keys of an unreachable target in up
  to three more rounds (after 2 s, 8 s and 20 s), with a short backoff
  between attempts. A pass that still leaves keys undelivered keeps its
  ring change for the next pass to cover (#2257).
- `nanocached-node`: one heartbeat that discovery neither answered nor
  refused (a blackholed path, a lost ack) kept the node silent for about
  20 s: the ack was waited for 10 s and the reconnect then waited out the
  5 s interval. Past the 15 s liveness timeout, discovery evicted the node
  and its next announce could send it back through a join with an empty
  cache. The whole heartbeat exchange is now bounded by the 5 s interval
  and the node reconnects at once when it runs out, so one lost heartbeat
  leaves a gap of about 10 s (#2253).

- `nanocached-proxy`: a failed dial to a node (a TLS mismatch, a certificate
  without the node's IP, a refused secret, a node at its connection cap) is
  logged as `WARN dial to backend <addr> failed: <error>`. It used to show
  only as `R`, `B` or `E` at the client, with nothing in the proxy log. On a
  plaintext proxy whose node hung up on the handshake, the line ends with the
  hint that `--tls-ca` may be missing. Like the backend connection lines,
  they are rate-limited per address (three every ten seconds, then one
  summary line), so a dead node under load does not fill the log. The proxy's
  announce and deregister warnings carry the same hint (#2260).

- `nanocached-node`: one source address could pin the whole
  `--max-in-flight-bytes` budget with uploads it never finished, and every
  value-carrying reply on other clients' connections then waited for it
  and was closed after 10 s: at the 1 MiB minimum, 16 connections from one
  address sending 65,000 bytes of a ~1 MiB `S` each left a `G` from
  another address unanswered (about 130 such connections at the 256 MiB
  default). Like the proxy, the node now charges a source IP's receive
  buffers (IPv6 per /64) against that source's share first, a quarter of
  the budget; the same 16 connections pin 256 KiB and the `G` is answered
  at once. A buffer that alone needs more than the share still grows
  against the rest of the budget, and connections of one source that each
  hold part of the share take the overdraft slot in turn, so no frame is
  refused and they do not wait on each other. Replies and multi-key frame
  charges are not charged to the share. Other nodes and the proxy get no
  exemption (the node cannot tell them from clients, and each of their
  few connections receives one frame at a time). At the 1 MiB minimum a
  single partial ~1 MiB request still fills the budget, as one request's
  buffer is all of it (#2155).

- `nanocached-node`: a draining node no longer acts on a heartbeat ack that
  was in flight when the drain fixed its rings. The heartbeat read
  `leaving` once per tick, before the heartbeat went out, and used it after
  the ack came back, so a roster in that ack could still replace
  `known_ring` (and queue a re-replication), and a `G` verdict could abandon
  the pending joiner's slot and revert `known_ring` under the drain's rings.
  Both now read `leaving` right before acting. The window between the
  shutdown signal and `leaving` is unchanged: the drain has fetched no rings
  there yet and the node is still serving (#2149).

- Docs: the in-flight byte budget's docs (`docs/deployment-operations.html`,
  `docs/getting-started.html`, `--help`) said only that a connection that
  cannot get its share in time is closed. They now say how cheaply
  unfinished uploads can pin the whole budget (one partial 1 MiB request at
  the 1 MiB minimum; about 130 connections at the 256 MiB default), after
  which every value-carrying reply elsewhere is closed after 10 s, and list
  the behaviour as accepted in `docs/architecture.html` (#2128). The
  per-source bound they described (about 2 MiB ×
  `--max-connections-per-ip`) is now a quarter of the budget (#2155,
  above).

- Node (`trace` feature only): the trace writer's queue was bounded in
  lines but not in bytes, and a trace line held whole key and namespace
  names, so with a stderr nobody read, 8,192 queued lines naming keys close
  to 1 MiB held about 8 GiB. Names are now shown up to 256 bytes followed by
  the count left out, and a line longer than 4 KiB is cut before it is
  queued, so the queue holds at most 32 MiB (#2089).

- Node: a join handoff `M` that reached a node after its drain had begun
  but before the drain had fetched the roster (the first seconds of a
  decommission, longer for an evicted node) was accepted, and its transfer
  ran alongside the drain without being aborted, sending keys to the
  joiner and marking copies dead while the drain handed the same cache to
  the entrants. A draining node now refuses `M` from the shutdown signal
  on, as it already did once the roster was fetched (#2088).

- Docs: the protocol page said the proxy answers `E <tag>` on a tagged
  connection. It always sends the bare `E\n`, untagged, like the node's `En`,
  as the answer to the oldest request still waiting, and then closes the
  connection. Every SDK already reads it that way (#2112).
- Proxy: started with `--port 0`, the proxy announced port `0` to discovery,
  which refused every announce (`Ed`), so the proxy never appeared in `Q`. It
  now announces the port its listener bound. The announcing refresher also
  starts only once the client and metrics listeners are bound: started
  before, a `Y` could reach discovery from a proxy whose bind then failed,
  and that exit sends no `Z`. The node, proxy and discovery log the bound
  metrics address, so `--metrics-port 0` shows the port taken (#2098).
- Node: a put-if-absent handoff (`U … A`, a re-replication's copy) that a
  node refused, because it held a newer value or a tombstone of a later
  delete, was still relayed to its joiner whose join discovery had not
  confirmed yet. A joiner that held nothing stored that older value and
  then refused the node's own transfer of the newer one, so it kept the
  older value (or got back a deleted key). Only a handoff the node stored
  is relayed now, as for a decommission's entrant (#2087).

- Proxy: when a primary's `m` sub-batch failed in transport (a node that
  stopped answering on an established connection), the retry asked that same
  primary first for every key and waited out a second `UPSTREAM_IO_TIMEOUT`
  before trying the replica; a single `G` of the same key asks the other
  owners first. The retry now asks a failed primary last, so an `m` costs one
  timeout, like a `G`. A per-key `W` still retries the fresh primary first
  (#2083).
- Discovery: an `M` send that stopped was always logged as "permanently
  failed to send M … after 3 attempts", including when it stopped because a
  newer generation of the same name had superseded the join, or because the
  join was abandoned. It is now logged as "stopped sending M to …" with the
  reason, and a send whose attempts ran out says so in that reason (#2051).

- Proxy: the roster was taken from whichever discovery replica answered
  first, not from the first one configured, so a healthy but slower first
  replica lost to a later one, and replicas that briefly disagreed could
  flip the proxy's ring from one refresh to the next. Every replica is
  still asked at once, but a later one's roster is used only once every
  replica listed before it has failed or gone 1 s without answering, as
  the SDKs and nodes keep to the configured order (#2048).

- Node: during a forwarding window (a join, a decommission or a
  re-replication), a plain `y` (batch touch) queued a forward for every
  occurrence of a key, and each one copied the cached value in full before
  the target's queue coalesced them, so a 3 KB frame naming a 200 KB key
  1,000 times grew the node by about 210 MB, and a larger value or frame
  could run it out of memory. A frame of distinct keys likewise copied
  every value it forwarded in one go before the queue's bound applied. A
  repeated key is now forwarded once, and a `y`'s forwards are queued in
  runs of at most 1 MiB of keys and values, each waiting for room in the
  target's queue like any other write (#2042).

- Discovery: a join started for a name right after that name's previous
  join was abandoned (the joiner re-registered while the abandon's `X` was
  still waiting, or after discovery gave up on it) sent its `M` to a member
  whose old handoff was still unwinding. The member refused it with `R`
  until the old transfer stopped, and discovery's three attempts all landed
  within milliseconds, so that member never got the `M` and the join waited
  out its migration timeout (60 s or more) before it was abandoned and
  started again. An `M` refused with `R` is now resent every second for up
  to 45 s, without using up the three attempts kept for connection and ack
  failures, and with no `X` after it if the join ends meanwhile (#2045).
  The 45 s count from the start of the send, not from the first `R`, so
  connection and ack failures before the first refusal (10 s each) no longer
  push the send past the 60 s migration timeout. Waiting for a dial permit
  counts against the same 45 s, and an attempt still in flight when they
  run out is cut off. While the `M` fan-out runs, the sweep cannot reap
  the join. A paused send no longer holds its dial permit, so with more
  than 64 members, or with members admitted mid-join, the sends queued
  behind refusing members dial during the pauses (#2102).

- Node and proxy: a `--discovery` address without a port (or with port 0,
  a non-numeric port, or an unbracketed IPv6 host) was accepted at startup,
  and every connect then failed with "invalid socket address", so the node
  never joined and the proxy never had a roster. Each address is now checked
  at startup and a bad one is a usage error naming it (#2050). A link-local
  IPv6 host with a numeric scope id (`[fe80::1%2]:8357`), which connects,
  is accepted by that check; a named zone (`%eth0`), which never connected,
  is refused with a message saying the scope id must be a number. With
  `--tls-ca`, the scope id is no longer part of the TLS server name, which
  made every TLS dial to such an address fail (#2090).

- Node: handoff tombstones were bounded by count only (65,536) and eviction
  removes entries only, so a burst of relayed deletes of distinct large keys
  during a join or decommission window pushed `used_bytes` far past
  `--max-memory`, and the next stores evicted the live set until the
  tombstones expired two minutes later: on a 4 MiB node, 64 deletes of
  512 KiB keys charged 33.9 MB and the next set evicted all but one of 1,000
  entries. Tombstones are now also held to an eighth of `--max-memory`,
  forgetting the oldest first and always keeping the newest; at the default
  256 MiB the count stays the bound for keys up to about 260 bytes (#2044).

- Node: a repeated handoff delete of the same key (a forwarded `d`/`D`
  relayed as `u` during a join or decommission window) queued a fresh copy
  of the key on every repeat while the tombstone kept the first one, so
  each repeat held an uncharged copy until it expired two minutes later; a
  joiner sent 1,000 deletes of one 512 KiB key grew from 3 MB to 504 MB of
  RSS. A repeat now queues the key the tombstone already holds and only
  refreshes its stamp (#2043).

- All binaries (`nanocached-node`, `nanocached-proxy`,
  `nanocached-discovery`, `ncd`, `verify-staged-join`): a command-line
  argument that is not valid UTF-8, such as a `--tls-cert` path with a stray
  byte, made the process panic with exit code 101 and a backtrace. It is now
  a usage error ("command-line argument is not valid UTF-8: ...") with exit
  code 1, like any other invalid option; `ncd` passes the arguments through
  untouched and lets the binary it runs report it (#2049).

- Node: a receive buffer that grew under the in-flight overdraft token kept
  it until its frame arrived, which only the client decided, so a client
  that stalled or trickled mid-frame made every other large upload that
  needed the token wait up to its 60 s frame deadline, and some were closed
  with "in-flight byte budget exhausted". Each growth under the token must
  now fill within 2 s plus 1 s per MiB; a buffer that falls behind is
  charged its growth and gives the token up if the budget has room, and its
  connection is closed otherwise. A connection that got the token after the
  pinned bytes had gone no longer gives it up to wait for bytes a larger
  charge queued ahead is owed, which once left every waiter waiting for
  bytes with the token free (#1995).

- Node: a receive buffer that grew under the overdraft token kept its whole
  grown allocation after its frame was answered when more than 64 KiB of the
  next frame had already arrived with it, charged only what it had been
  before the token: after the frame was split off, the buffer's reported
  capacity covered only what lay past the split, so neither the rebuild nor
  the next growth ran. The token was free again, so every connection that
  took it after could do the same, and a node with an 8 MiB budget reached
  114 MB of RSS with 120 connections each stopped 100 KB into its next
  store (32 MB when stopped under 64 KiB). The buffer is now rebuilt to what
  it holds once the token is gone, and what it holds beyond 64 KiB is
  charged, or taken under the token again within its bound (#2040).

- Node: `/metrics` gave distinct namespaces the same `namespace` label, so
  the scrape held duplicate series: names that are not valid UTF-8 all
  decoded to `�`, and a short name could be spelled like a long name's
  elided label. A name the label cannot copy exactly (not valid UTF-8, or
  containing `…[`) now gets the length-and-hash suffix whatever its length
  (#1937).

- Node: an `X` that arrived while a join source replayed the clears queued
  during its last key was answered as cancelled, but the node still completed
  the join and reported `C`; a replay that failed every attempt rolled back
  the marks but left `known_ring` on the abandoned join's ring until the next
  heartbeat. The replay now runs before the final abort check and before
  `known_ring` moves (#1938).

- Node: the background sweep ended a round as soon as one batch removed
  fewer than 2,000 entries. A queued key a client had rewritten or deleted
  meanwhile, or a marked copy kept, left the rest of the expired backlog for
  the next round 5 s later, roughly 400 entries a second however large it
  was. The sweep now continues while its queue still holds candidates
  (#1939).

- Proxy: a connection turned away by `--max-connections` or
  `--max-connections-per-ip` was sent `B` and closed with the client's `A`
  frame unread, which made the close a reset that can discard the `B`. The
  proxy now refuses as the node and discovery do (#663): a bounded write, a
  half-close and a short drain, under the shared cap on concurrent refusals,
  and no plaintext reply once TLS is on (#1940).

- Discovery, node: a retried `M` of a join generation that a newer
  generation of the same joiner had superseded was followed by an `X`, and
  since `X` names only the joiner, the node aborted the newer generation's
  handoff (discovery then waited out the migration timeout for its `C`), or,
  had that handoff completed, restored its handed-off copies and reverted its
  ring under a member. Discovery now sends no `X` for a superseded
  generation, and the node rejects an `M` of an older generation than the
  handoff it holds for that joiner instead of aborting or replacing it
  (#1994).

- Proxy: a repeated `A` on an authenticated connection with requests
  pipelined behind it got `E` followed by a reset. The proxy now drains what
  is still arriving after that `E`, as it already did after a malformed frame
  (#1408, #1941).

- Proxy: the `E` for an upstream failure (a backend that failed the request,
  or an `i`/`k`/`x` whose outcome is unknown) closed the connection with the
  requests pipelined behind it unread, which made the close a reset that can
  discard the `E`. The proxy now drains what is still arriving after that
  `E` too (#2002).

- Proxy: a `D`/`d` whose primary stayed unreachable through the retry was
  answered with an error and no other owner was sent the delete, so a later
  `G` that fell back to a replica returned the deleted value, and the replica
  kept it once promoted. The other owners now get their delete before the
  client gets the error; a later request on the key from the same connection
  still waits until those legs are enqueued. A `W` is retried as before
  (#2016).

- Proxy: a `ttl=0` touch (`t`, `t … G`, `y`) whose primary dropped the
  connection after the frame may have reached it was answered `E` and no
  other owner was sent the touch, so a later `G` that fell back to a replica
  returned the value the client had expired, and the replica kept it once
  promoted. The other owners now get their plain touch before the client
  gets the `E`; in a `y` answered `E`, so do the keys whose primary leg never
  left. A primary leg whose frame never left (the re-fan, or the batch's
  retry pass, found the primary still unreachable) is answered `R` or `W`
  as before and touches no other owner, so the resend those answers invite
  still finds the value. A first attempt that is re-fanned still sends the
  other owners nothing until the primary has answered (#2046, #2074).

- Node: a decommission that retried a key's transfer after a refused or
  failed attempt resent the value and TTL it had read before the first try.
  A client write that landed during the backoff (or the reconnect) was
  forwarded to the entrant first, and the retry's unconditional `U` then
  overwrote it with the older value, losing the write at R=1. Each retry now
  reads the entry again, and a key deleted or expired in the meantime is
  skipped like one gone at the first read.

- Node: a multi-key `o`/`y` forward grouped its keys by target address only.
  With a leave window and a re-replication window open at once, keys for the
  same survivor from both windows were sent on one window's connection and
  token, where a later single-key forward on the other connection could
  overtake them and leave an older value on the owner. Keys are now grouped
  by forward connection.

- Discovery: if a join was abandoned while a ready node's `M` was still
  connecting or authenticating, the abandon's `X` (sent on its own
  connection) could reach the node first and do nothing. The `M` then landed
  and was acked, so the node started a handoff to a joiner discovery had
  already dropped, which kept its only migration slot busy and could make the
  next join's `M` be refused with a conflict. Discovery now checks the join
  again once an `M` is acked and, if it was abandoned, sends that node an `X`
  of its own; a join promoted in the meantime still counts as a success.

- Proxy: in a cluster a `D`/`d` sent the other owners their delete at the
  same time as the primary. When the primary failed or answered `W`, the
  retry reached a replica that had already deleted its copy and answered the
  client `N` for a key that existed. The other owners are now sent the
  delete only after the primary has answered, as for an expiring touch
  (#934), and a later request on the key from the same client connection
  waits for those legs, as behind an expiring touch (#1847).

- Discovery: a join that finished because the last member it still waited
  for was replaced (a restart under a new name at the same address) was
  not marked completed, unlike one finished by a `C`. An `M` send of that
  join still retrying then took it for abandoned and sent `X` to a member
  that had already completed its handoff, which made that member revert
  its ring and restore the copies it had handed to a node now listed as
  joined (the #1870 failure, by the other way a join ends).

- Node: a discovery replica whose host vanished without closing the
  connection (power loss, a black-holed route) right after the node
  re-registered with it held that registration until shutdown: the node
  waited for the answer to its `P` with no timeout, so it never redialed or
  heartbeated that replica again and, if it was the primary, stopped adopting
  its rosters. The answer is now awaited for 10 s like the heartbeat ack, and
  the node redials after that; the node's connection to discovery also has TCP
  keepalive on, so a join waiting on a vanished host ends too (#1893).

- Proxy: a shared backend connection with nothing pending watches its socket
  for the node closing it or sending unsolicited data. If a request was
  queued, written and answered between the reader finding nothing pending
  and its read of the socket, the start of that reply was taken for
  unsolicited data: the connection was poisoned and every request already
  written on it failed, an `i`/`k`/`x` with a fatal `E` that disconnected
  the client. Data that arrives while the reader is idle now goes to a
  request queued in the meantime, and is still treated as a desync only
  when none is (#1892).

- Proxy: `nanocached_proxy_upstream_failures_total` no longer counts the `E`
  the proxy answers a client's own protocol error with (a request before
  authentication, a second `A`, a malformed or oversized frame). No backend
  was involved, and none of these counts in `..._requests_total`, so anyone
  who could reach the port could raise the proxy's upstream error rate
  (#1891).

- Discovery: the 4 KiB request limit was checked against everything buffered
  on a connection rather than the frame being parsed, so a connection whose
  frames were each within the limit was closed when they arrived together,
  and a frame really over the limit got a bare close instead of the `Ed` the
  protocol lists. The limit now applies per frame, a frame over it is
  answered `Ed` before the connection closes, and discovery refuses to start
  with a secret too long for an `A` frame to fit the limit (#1890).

- Discovery: when a ready member's `M` ack was lost or slow and the member
  reported its handoff complete in the meantime, the retry of that `M` found
  the join gone and sent the member an `X` as if the join had been
  abandoned, so the member ended its forwarding window early, reverted its
  ring and restored the handed-off copies while the joiner was already a
  member; discovery also logged the successful join as abandoned. A retry now
  stops without an `X` once the join it was for has completed (#1870).

- Node: connections each part-way through a large frame, whose receive
  buffers together held most of `--max-in-flight-bytes`, each waited for a
  buffer doubling only the others could free, so none of them finished until
  the idle timeout (60 s) closed some with "in-flight byte budget exhausted
  while receiving a request". A doubling the budget cannot cover now takes
  the node-wide overdraft slot that frames and replies already use, and grows
  without a charge until its frame has been answered, one connection at a
  time (#1869).

- Node: a decommission drain (SIGTERM) that interrupted a join handoff this
  node was still sending left out every key the join had already sent: it
  read them as dead copies, though aborting the join makes them live again,
  so they went only to the abandoned joiner — lost at R=1, one copy short at
  R≥2 — and were not counted as left behind. A re-replication starting while
  a transfer was still running had the same gap. A join holds its marks until
  discovery confirms it, whether or not its transfer has finished (#1868).

- Proxy: a touch with a TTL other than 0 that had to wait behind an earlier
  request on its key kept the next request on that key (on the namespace for
  a `y` of more than 64 keys) waiting until every owner had answered the
  touch, instead of only until its frames were enqueued. Only an expiring
  touch (TTL 0) holds the key past that point (#1865).

- Proxy: the replica legs of an expiring touch (`t ... 0`, `y ... 0`) are
  sent only after the primary has answered, outside the connection's
  pipelined order, so a write pipelined behind it on the same key reached the
  replica first and the late touch expired the acknowledged value there. An
  expiring touch now holds later same-key requests of its connection back
  until its replica legs are enqueued, like the result of an `i`/`k`/`x`
  (#1847).

- Proxy: the `L` roster fetch accepted what the node's roster parser rejects:
  an entry body not ending in `\n`, extra header or entry fields, and a
  replication factor above the roster limit. A response whose lengths
  disagreed with its body built the ring from shifted slices. It now applies
  the same checks (#1856).

- Node: the `T` roster fetch behind the decommission drain and the eviction
  re-replication accepted what the heartbeat ack and `L` parsers reject: an
  entry whose lengths disagreed with its body (no `\n` after the token), an
  extra header or entry field, and a replication factor above the roster
  limit. Such a response from a buggy or version-skewed discovery built the
  ring and tokens from shifted slices. The three now share one header and
  entry parser (#1850).

- Discovery: the "L served despite dissent" and "refusing L" WARNs shared one
  limiter of 1 line per 10 s, so a served WARN written just before the
  dissent became a strict majority swallowed the refusal line, and `L` then
  answered `B` with nothing in the log saying why. Each now has its own
  limiter (still 1 line per 10 s each, names capped at 5) (#1826).

- Proxy: one per-address budget of 3 lines per 10 s covered every backend
  exit line, so an address that kept closing connections cleanly used it up
  and the WARN for a connection poisoned by a frame the node rejected, in the
  same window, was only counted. Poison WARNs now have a budget of their own
  (still 3 per 10 s per address). The count of lines left unwritten when the
  flapping stopped was also never reported; it is now written by the next
  roster refresh after its window ends, or when the address leaves the live
  set (#1824).

- `tests/e2e/lr.sh`: when a membership wait failed, the script exited and its EXIT trap removed the containers, but the backgrounded `stats.sh`, the Python load and the .NET probe subshells kept running. The trap now stops them first (TERM, at most 5 s, then KILL) and removes the load container too, which is not named with the run's prefix. `NODE`/`DISC` are exported, which clears shellcheck SC2034 (#1829).

- `tools/conformance`: the `scenarios.sh v6` secret scan hid grep's errors (`2>/dev/null`), so with no output files, or only empty ones (every driver produced nothing), it reported 0 leaks and exited 0. It now exits 1 when there is nothing to scan or grep fails (status 2); the leak check itself is unchanged (#1828).

- `tools/conformance`: `compare.py` (the last step of `run.sh`) exited 0 when a cell had no record (`--`: a driver crashed or never ran), and an SDK that produced no record at all disappeared from the matrix, so a run could pass with a whole column missing. It now exits 1 on `--` cells and when an expected SDK has no record; `run.sh` passes the SDKs it was asked to run (`compare.py --sdks`), so a deliberate subset still passes (#1827).

- Discovery: new node registrations (`P`) and new proxy registrations (`Y`)
  from one source spent one shared burst of 64, so on a host, NAT address or
  IPv6 /64 running both, proxies re-registering after a discovery restart
  could use up the burst the nodes need inside the startup grace, and the
  reverse. Each kind now has its own burst and pacing (#1798).

- Discovery: the replication-factor dissent WARN written when `L` rebuilds
  its cached answer was not rate limited and listed every dissenting node,
  so a flood of fake nodes with generation bumps between `L` calls produced
  one multi-megabyte line per `L` (65,000 names, about 2.4 MB). It is now
  limited to one line per 10 s (the rest counted in a summary) and lists the
  first 5 names followed by a count (#1717).

- Discovery: `Y` (proxy announce) registered new proxy names with no
  limiter, so one connection looping `Y` under fresh names filled the
  1024-entry proxy registry in milliseconds and real proxies with new names
  were refused until the fakes timed out. New names now share the per-source
  limiter `P` uses (a burst of 64, then one per 2 s); a refresh of a known
  name is never gated. The `INFO proxy deregistered` line a `Z` writes is
  now rate limited like the node register and announce lines (#1716).

- Node, discovery: the number of rejected connections lingering in their
  busy-reply drain (up to 200 ms each, for a peer that does not close) was
  bounded only by the accept rate, since a connection turned away by the
  per-IP cap no longer holds a global slot (#1664). At most 128 rejected
  connections now drain at once; past that a rejected connection gets a
  non-blocking busy reply and is closed at once, with no drain (#1720).

- `tests/e2e`: the diagnostic scripts `i92.sh`, `i93.sh`, `i96.sh`, `lr.sh`,
  `joinstale.sh` and `repro582.sh` always exit 0 after printing what they
  measured, and the README did not say so. Its table now marks them
  "No verdict" (and lists `joinstale.sh` and `repro582.sh`), all six remove
  their containers on exit (`i92.sh` and `repro582.sh` had no `EXIT` trap),
  and a setup wait that is not met (`i93.sh`'s `wait_members` and A's
  handoff, and the membership waits of `i96.sh`, `lr.sh` and `joinstale.sh`)
  now ends the run with exit 1 instead of printing a result that is not one
  (#1745).

- `tests/e2e`: `cl.sh` (and so every scenario that sources it) and `i92.sh`
  defaulted `NODE`, `DISC` and `PROXY` to the `:0.3.0` images, so forgetting
  to pass them ran years-old binaries without a word. They now default to the
  `:dev` tags the scenario headers tell you to build, which fail at once when
  the image does not exist (#1744).

- `tests/e2e/freshjoin.sh`: a mistyped `MODE` fell through the `case`, so
  only the join ran and the script reported PASS. An unknown `MODE` now
  exits 2 with the list of valid modes before anything is started (#1743).

- `tests/e2e/restart.sh`: unlike the other scenarios it had no minimum number
  of load operations, ignored the result of `verify.py seed`, and only
  printed the untouched-range `verify.py check` (without a time bound). It
  now fails when the load did fewer than `MIN_OPS_S` (10) ops per second,
  when the seed fails or times out, and when the check (bounded to 300 s)
  is not clean or gives no result (#1742).

- `tests/e2e/reclaim970.sh`: the exit codes of `reclaim970.py seed` and
  `apply` were not checked, and the PASS test was "some class reports 0 keys",
  so a failed seed could still pass; it also printed its FAIL line twice when
  keys were left and had no `EXIT` trap. A failed or timed-out seed or apply
  now fails the run, all three classes (r, e, k) must report 0, each failure
  is printed once, and the containers are removed on exit (#1741).

- `tests/e2e/steady582.sh`: the header required the load's misses, the
  untouched range's misses, the `k0..k19999` misses and the versioned writer's
  stale/miss counts to be 0, but the script only echoed them (it failed only
  when the load did not finish) and had no `EXIT` trap, so Ctrl-C left the
  containers behind. It now asserts those zeros and the load's minimum ops,
  treats a missing result line as a failure, and removes the containers on
  exit (#1740).

- `tools/conformance`: `scenarios.sh v6` only printed `secret appears in N output files` when the auth secret leaked, and `compare.py` (the last step of `run.sh`) printed FAIL/DIFF cells without a failing exit, so both exited 0 on a violation. `scenarios.sh v6` now exits 1 when `secret_leaks.txt` is not empty and `compare.py` (so `run.sh`) exits 1 when any cell is FAIL or DIFF (#1739).

- `nanocached-node`: a forwarded handoff write (`U`, `u`, `f`) answered `R`
  was treated as a generic failure. Each forward to that address dialed it
  `KEY_TRANSFER_ATTEMPTS` times and every later one once more, until the
  30 s window closed, although the drain, the re-replication and the
  handoff paths write such an address off at once. A forward that gets `R`
  now stops retrying, and the forwards that follow inside the window do not
  dial the address; the same goes for the join transfer's retries (#1718).

- Proxy: a deferred `m`/`o`/`y` (one pipelined behind an `i`/`k`/`x` on a key it
  carries) registered an entry per key in the connection's ordering map, and
  they stayed until a later registration crossed the sweep threshold, so an
  idle connection kept tens of megabytes (about 25 MB for a 1 MiB batch of
  short keys) outside `--max-in-flight-bytes`. A batch of more than 64 keys now
  registers for its namespace as a whole: a later request on any key of that
  namespace waits for it. (#1711)
- Proxy: an `i`/`k`/`x` dispatched inline behind an earlier one that returned
  early (no roster, or no owner for its key) released its ordering signal at
  once instead of after the earlier command's, so a pipelined same-key
  request could be enqueued on the replica ahead of that command's result.
  The signal now waits for the earlier command as it would have after a
  normal return. (#1713)
- Proxy: a backend that closes each connection right after the handshake (so
  the redial backoff resets every time) logged its exit line once per
  request. The lines are now limited per backend address (3 per 10 s), with
  the number dropped reported ahead of the next line written. (#1715)
- `nanocached-discovery`: a `V` (leave) from a member of the join in flight
  was answered `R` only after the abandon's fan-out, which sends `X` to every
  remaining ready member and starts the next join's `M` sends; against a
  member that accepts and never answers that took 10 s per attempt, so the
  leaving node logged `leave timed out` for a leave discovery had already
  applied and its exit was delayed by the wait. The `R` is now written right
  after the removal, as the `C` ack already is, and the abandon runs after
  it (#1662).

- `nanocached-node`: a handoff target that refused with `R` was never
  written off, so one such address could use up the decommission drain
  budget. The only refusal a node sends to a `U` is `R` followed by closing
  the connection, when the membership token does not match, which happens
  when the address is now served by a different process than the one the
  sender's roster names. #1595 made `send_handoff_set` treat every non-`S`
  ack as a refusal of that one key, so the drain made three attempts per key
  for that address (about 300 ms of backoff each) and the re-replication
  pass logged a WARN per attempt. With 38 keys each for a refusing and a
  healthy entrant and a 3 s budget, 28 of the healthy entrant's keys were
  left behind. An `R` now writes the address off at once in both the drain
  and the re-replication pass and is not retried; an ack other than `S` or
  `R` still concerns that key only, as in #1595 (#1660).

- `nanocached-discovery`: a `J` under a new name from the address of a
  `Joined` member removed that member whether or not it was still alive.
  The address is the connection's source IP plus the port the `J` declares,
  so a second process on the same host started with a live node's
  advertised port (or any holder of the auth secret sharing its source IP)
  took the live member out of the roster at once, and its next `P` was
  answered `G`: the node dropped its cache and joined again. The old name is
  now replaced at once only when it has sent no heartbeat or announce for
  `CONTACT_BREAK` (9 s, the age at which a missed heartbeat is recorded). A
  member heard from more recently leaves the collision undecided: the new
  name's join is held, and the sweep decides. The old name is replaced as
  soon as it has been silent for `CONTACT_BREAK`, so a node restarted
  within a few seconds still gets the join without the refused `M` and the
  second handoff (#1616), or, if the old name is heard from again, it stays
  and the new name joins as before #1616. The hold lasts at most
  `CONTACT_BREAK` from the old name's last heartbeat, holds up the names
  queued behind it for that long, and is not decided on a sweep that
  follows a pause of discovery (#1663).

- `nanocached-node`, `nanocached-discovery`: a connection turned away by the
  per-IP connection cap kept its global connection slot while the busy
  reply was sent and drained (up to 200 ms on a plaintext listener, which
  reads from the peer until it closes). A source at its per-IP cap could
  therefore hold global slots by churning rejected connections it left open
  and make other sources get `B`: with `--max-connections 4
  --max-connections-per-ip 1` and one connection held, three more from the
  same IP rejected and kept open filled all four slots. The global permit is
  now released before the reply. The proxy already dropped it first
  (#1664).

- New protocol limit, `nanocached-node` and `nanocached-proxy`: an `o` or `y`
  whose namespace length times its number of keys is over 64 MiB (67,108,864)
  is refused from its header: a node answers `En\n` and closes the
  connection, the proxy answers `E\n` and closes the client's connection
  without sending anything to a node. The limit applies always, not only
  while the cluster changes. During a join, a decommission or an eviction's
  re-replication each key of an `o` or `y` is forwarded as a `U` of its own,
  and every `U` repeats the namespace, so one frame of up to 1 MiB with a
  500 KB namespace and about 90,000 one-byte keys made the node send about
  45 GB to each forward target, one `U` at a time on the target's single
  connection, with every later forward to that target waiting behind it (a
  5.8 KB frame with a 4 KB namespace and 200 keys sent 824 KB). The limit
  caps what one frame can ask for at about 64 times its size. The SDKs send
  at most 400 keys in a frame and reach it only with a namespace over
  167,772 bytes; a namespace of 180 bytes or less cannot reach it at any frame
  size. The forwarded frames are the `U` frames the previous release already
  accepts, so a rolling upgrade is unaffected, and the proxy refuses such a
  frame itself so the node's close never lands on a backend connection other
  clients share (#1665).

- `tests/e2e/incrtrace.py`: the lines a node still has queued for its stderr
  when it is SIGKILLed are lost without a `TRACE dropped lines=` marker (the
  marker is written for a full queue only), and the replica that takes over
  then serves an increment whose old value no traced increment produced,
  which `chaos.sh` asserted as `value_from_nowhere`. Measured on a trace-built
  node: with nothing reading stderr, 1,500 acknowledged increments left 288
  lines on the pipe and no marker, and on a loaded host 2 of 500 nodes killed
  right after an acknowledgement had lost that increment's line. `chaos.sh`
  now records each SIGKILL (`killed.txt`) and `incrtrace.py --killed` does not
  count a step when the node that applied the last traced increment before it
  was killed between the two and the increments the loader sent without a
  traced application cover what the key's steps jump over; it prints it as
  `NOWHERE_AFTER_KILL` (`value_from_nowhere_after_kill`). A step no kill and
  no unmatched increment accounts for still fails the run. The node keeps
  its queue and writer thread, so a stalled stderr reader still cannot stop
  the runtime (#1666).

- `nanocached-proxy`: the result of an `i`, `k` or `x` reached the replicas
  outside the client's request order. The replica write of the result (a plain
  set or delete) can only go out after the primary has answered, so a request
  pipelined behind it on the same key was already on the replica, and the late
  result overwrote it: `i` then `D` on one connection left the key deleted on
  the primary and holding the counter on the replica (200 of 200 rounds), and
  two pipelined `i` left the replica one behind (116 of 200 rounds on the
  multi-thread runtime). A request of the same connection that touches the key
  (a single-key request, an `m`/`o`/`y` carrying it, a `c`/`F` covering it) is
  now dispatched only after the result's frames are enqueued on the replicas;
  requests on other keys and on other connections do not wait. A same-key
  request that is not an `i`/`k`/`x` and is pipelined behind one costs a round
  trip to the primary; an `i`/`k`/`x` behind another one does not wait (its
  primary frame goes out at once and only the write of its result to the
  replicas waits for the earlier one's), so a burst of increments of one key
  on one connection stays pipelined at the primary. A replica write that fails
  and is re-sent, and an `i`/`k`/`x` re-run after a stale-view `W`, stay
  outside the order (#1659).

- `tests/e2e`: `scalein.sh`, `proxydrain.sh`, `proxykill.sh`, `freshjoin.sh` and
  `chaos.sh` ran `verify.py seed` and `check` without a time bound (`chaos.sh`
  bounded only its final check), so a hung cluster hung the script instead of
  failing it. Both now run under `tmo 300` in a named container, which the
  cleanup removes; a seed that fails or times out ends the run, and a check
  that gives no result fails it (#1622).

- `tests/e2e/chaos.sh`: the load ran `ROUNDS * ROUND_BUDGET + 30` s, which left
  out the up to 90 s `HEAL_BUDGET` wait of each decommission round, so in the
  worst case the last rounds ran with no load and the miss and corrupt
  assertions on it said nothing about them, with nothing checking that the
  load outlived the rounds. The load now covers the heal waits, and the run
  fails when the load had already ended as the last round finished. The
  script also removes its containers on exit (an `EXIT` trap, as the other
  scenarios have), so a Ctrl-C no longer leaves them running (#1621).

- `tests/e2e`: `scalein.sh`, `proxydrain.sh` and `proxykill.sh` did not enforce
  the PASS conditions in their headers. `scalein.sh` ignored the result of the
  wait for membership 3 -> 2 (at R=2 a decommission that never handed off
  still passed on the replica's copies), `proxydrain.sh` only printed a
  timeout when the `Q` roster did not drop to 1 proxy, and `proxykill.sh`
  printed `fail=1` but exited 0. Each is now a failure with a message, and
  `proxykill.sh` exits non-zero (#1620).

- `tests/e2e`: `freshjoin.sh` printed `FAIL: ...` and `fail=1` and exited 0,
  and `restart.sh` printed `FAIL` for a membership step that timed out or a
  load that did not finish, and its miss count, without failing on any of
  them (its header and the README say it must see 0 misses). Both now exit 1
  on a failure; `restart.sh` also fails when the load printed no result line
  (#1661).

- `tests/e2e/chaos.sh`: with `INCR_ORACLE=1` the run ignored `incrtrace.py`'s
  exit status and read its last line, so a script that died with a traceback
  left no `trace_lines`, skipped the "no TRACE lines" branch and passed with
  `over_applied` and `value_from_nowhere` never checked. A non-zero exit, or a
  last line that is not the summary, now fails the run (#1618).

- `tests/e2e`: `load.py` initialised its `corrupt` counter but never
  incremented it, and wrote the same constant value to every key, so the
  `"corrupt": 0` assertions in `scalein.sh`, `proxydrain.sh`, `proxykill.sh`,
  `freshjoin.sh` and `chaos.sh` could only hold. The loader now writes the
  value `verify.py` seeds for the key (it encodes the key) and counts any
  other bytes read back as `corrupt`, and those scripts also fail when the
  load completed fewer than `MIN_OPS_S` (10) ops per second of its run (#1619).

- `nanocached-discovery`: a pause of the discovery process longer than a
  join's migration timeout (a stop-the-world of a minute or more, `SIGSTOP`,
  a paused VM) abandoned the join on the first sweep after it resumed, as
  `migration timeout`, though the nodes had not been given any time to
  answer. The sweep already gave every node and proxy a fresh liveness
  window after such a pause; the join's migration timeout now does not count
  the time discovery was not running either, so the join carries on and the
  joining node is not sent back to start over (#1617).

- `nanocached-discovery`: a node restarted on the same address while its
  old name was still a member (within the liveness timeout of a `kill -9`)
  stalled its own join and ran the handoff twice. The old name stayed in
  the roster, so the join's `M` for it went to the new process, which
  refused it (`membership token mismatch`); the live members completed
  their handoff, and the join waited until the old name was evicted,
  was abandoned (`ready member evicted mid-join`) and started again from
  scratch. A `J` under a new name from the address a `Joined` member holds
  now drops the old name at once, as an eviction would: it leaves the
  roster, is recorded as departed, and is no longer waited for by a join
  in flight (#1616).

- `nanocached-proxy`: the replica write of an `i` (INCR) result could be
  over the node's 1 MiB request limit and poison the connection every client
  of the proxy shares. The proxy turns the node's `I <value> <ttl>` into an
  `S` for the replicas, which carries the value (up to 20 digits) and the
  TTL where the client's `i` carried only a delta, so an `i` at the client
  frame limit gave a replica `S` the node refused (`request is too large`, a
  bare `En` and a close); the requests of other clients already written on
  the connection then failed with an unknown outcome. An `i` whose namespace
  and key exceed 1,048,512 bytes is now refused at its header, before the
  primary applies it, and a backend frame that would be over the node's
  limit once tagged is never written: it fails as not sent and the
  connection is left alone (#1590).

- `nanocached-proxy`: a discovery server with no node registered (a fresh
  process, or one the nodes had stopped heartbeating to) answers `L` with
  `N 0 R`, and the proxy counted that as a successful fetch. Listed first in
  `--discovery`, it won the race on every refresh, so the proxy published an
  empty ring, dropped every backend connection slot and answered every
  request `B` while the next server held the full roster. An empty roster is
  now a failed fetch, like `B`: the race moves on to the other servers, and if
  every server is empty the proxy keeps the ring it has (#1591).

- `nanocached-node` (built with the `trace` feature, which the released
  images are not): TRACE lines were written to stderr with a blocking
  `eprintln!` on the request path, so a log pipe nobody was reading (a
  collector under pressure) stopped the whole node once it was full: with
  stderr unread, a standalone node answered 571 traced sets and then no
  request at all, traced or not. The lines now go through a bounded queue
  to a writer thread; those that do not fit are dropped and counted, a
  `TRACE dropped lines=<n>` line reports them in the stream and at
  shutdown, and `incrtrace.py` leaves its value-from-nowhere assertion at 0
  for logs that contain one (#1623).

- `nanocached-node`: the decommission drain wrote a live entrant off for
  30 s after one key was refused three times, and the re-replication pass
  did the same to a target. The write-off was meant for a node that is down but
  still listed, yet `send_handoff_set` also fails for any ack other than
  `S`, so a live node that refused a single entry had every later key
  bound for it left behind without a try. Only failures to reach the node
  (dial, handshake, write, a closed or silent connection) now count toward
  the write-off; a refused entry is left behind and the next one is
  offered. The drain also checks that the entry still exists before it
  consults the write-off, so keys deleted, expired or held only as dead
  copies are no longer counted in `N entr(ies) could not be handed off`
  (#1595).

- `nanocached-node`: a replica that a leave or an eviction promoted to a
  key's primary refused `INCR`, `CAS` and `CAS-delete` on that key with `W`
  until it adopted the new ring, up to a heartbeat and longer while a join
  was pending on it. A key the node's own ring granted at rank 2 was judged
  by that ring alone, so the newer list discovery had already published,
  which the client followed, was never consulted, and the refresh before
  the `W` re-evaluated the same predicate. The published ring now makes
  this node the primary there too; a node that is only a replica under it
  still answers `W` (#1589).

- `nanocached-proxy`: a source IP's in-flight byte share was forgotten as
  soon as its last connection ended, even while requests that connection
  had dispatched were still charged (a client write error ends the
  connection before a slow node has answered them). The IP's next
  connection then got a fresh, full share on top of the bytes still held,
  so a client that sent large requests and reset repeatedly could hold
  more than one share, up to the proxy-wide budget, for as long as a node
  stayed slow. The share is now kept until its last charge is released, so
  the next connection finds those bytes still charged to its IP (#1538).

- `nanocached-node`: a SIGTERM could be held for up to 10 s by a discovery
  server that accepted the connection and never answered. The auth exchange
  and the registration and heartbeat writes were not cut short by shutdown,
  and `run` waited for the cache task, which cannot finish while the
  heartbeat task is alive, before reaching the heartbeat join that is
  bounded at 5 s. On top of the 10 s drain this approached a 30 s stop
  grace. Shutdown now cuts those writes and the exchange short, and the
  bounded heartbeat join comes first (#1533).
- `nanocached-discovery`: when the path between discovery and the whole
  fleet was cut and healed after the first evictions but before the last
  (the nodes' heartbeats fall at different phases of the 5 s interval, so
  they cross the liveness window on different sweep ticks), the evicted
  nodes were sent back through a join and emptied their caches: a node
  still listed counted as one the cluster had moved on with, although it
  had been cut off just the same and had taken nothing over. A member
  whose heartbeats stopped arriving for 9 s or more — at least one did not —
  across a node's eviction no longer counts as one the cluster moved on
  with, so it does not make that node start over; the evicted nodes are
  registered with their caches as when every node was evicted together. A
  survivor whose heartbeat was merely late, by less than 9 s, still counts
  as in contact throughout (#1479).
- `nanocached-node`: the decommission's leave notification was not bounded
  by the drain budget. It went to the discovery replicas one after another,
  each allowed 10 s, so replicas that accepted the connection and never
  answered added 10 s apiece past the budget the stop grace is sized
  against, and the first of them kept the others from being told until its
  turn was over. The replicas are now told at the same time and the whole
  notification gets what is left of the budget, at least 2 s; what was not
  delivered in time is logged and left to the liveness timeout (#1535).
- `nanocached-discovery`: a member that had been served the roster without
  an evicted node, and then lost one heartbeat (a connection reset by a load
  balancer or NAT, one read or write error; the node waits an interval and
  reconnects), could make that node be registered with its pre-eviction
  cache instead of being answered `G` when it came back later: it served
  older values and deleted keys for as long as it stayed away (up to an
  hour; in a two-node cluster one dropped heartbeat was enough), and the
  survivors' reclaim pass dropped the newer copies. Discovery now keeps, per
  member, the gaps of 9 s or more between its heartbeats and asks whether one
  of them spans the eviction: only a member cut off across it stops
  counting, and a gap that began after the eviction, or that spans some
  other node's departure, no longer hides it (#1523).
- `nanocached-discovery`: in the same partial-eviction window, whether the
  evicted nodes kept their caches depended on arrival order. A member that
  was still listed but silent since before the eviction counted as one the
  cluster had moved on with until its first heartbeat after the heal showed
  its gap, so an evicted node whose announce reached discovery first was
  sent back through a join and emptied its cache. A member not heard from
  since the eviction and silent for 9 s or more is now treated as cut off
  straight away, so the verdict is the same whichever reaches discovery
  first. A member silent for less than 9 s still counts as in contact. The
  pause guard's refresh of the liveness window after a stall of discovery
  does not count as hearing from a member. Three nodes at R=2 and 40 keys, A
  and B evicted and the path healed with their announces arriving before the
  third node's heartbeat: 24 of 80 copies lost before, none after (#1532).
- `nanocached-node`: clearing one namespace left the handoff tombstones of
  that namespace's keys in place, while clearing the whole store dropped
  them. The tombstones stayed charged to the memory bound for their
  two minutes, and refused the put-if-absent copy of a key written again
  after the clear within that time, so the key could be one copy short
  after a membership change. Clearing a namespace now drops its tombstones
  and gives their bytes back, as clearing everything does (#1491).
- `nanocached-node`: a delete (`D`, `d`, or a relayed one) that found its
  key present but already past its TTL removed the entry and answered
  as if it had not been there without counting the removal, so
  `nanocached_node_expirations_total` undercounted by the number of
  deletes that hit an expired entry. Every other lazy removal (a get, an
  `INCR`, a touch, a compare, the sweep) was counted. The delete now
  counts it too (#1490).
- `nanocached-proxy`: a refused `A` that asked for response tags was
  answered `En\n`, where a node answers `EnT\n` and a discovery server
  `EdT\n`. The proxy now echoes the `T` too, so a client reads the same
  reply whichever it dialed. A refused `A` without `T` is unchanged (#1398).
- `nanocached-node`: a touch forwarded to a joiner goes out as the value
  with its new TTL, in an `S`/`s` frame, and a value stored without a TTL
  within a few bytes of the 1 MiB request limit grows by the TTL field when
  one is added. The joiner refused that frame as over the limit (`En`, then
  a close), all three attempts failed, and it kept the old TTL. A forwarded
  write whose `S`/`s` frame would be over the limit now goes out as the `U`
  frame, which has an allowance for exactly this kind of overhead; every
  other forward is unchanged (#1536).
- `nanocached-proxy`: a request whose declared size was over the 1 MiB
  limit was answered `E` and the connection closed at once, with the rest
  of the request still unread. Closing a socket with unread bytes sends a
  reset, which could discard the `E` before a client that was still
  writing the body read it. After an authenticated client's refused
  request the proxy now half-closes, reads what is still arriving (at
  most a request's worth, for at most one second) and then closes, as the
  node does (#1408).
- `nanocached-discovery`: a request that did not parse (an unknown command,
  `A 0`, a length that is not a number, a stray token) closed the
  connection without a byte. It is now answered `Ed\n` before the close,
  as the protocol page lists it and as a node answers `En\n` (#1408).
  Before closing, the server half-closes and reads what the client is
  still sending (at most a request's worth, for at most one second), as
  the node and the proxy do after their `E`: a request is refused from its
  header while its body may still be arriving, and closing a socket with
  unread bytes sends a reset that could discard the `Ed\n` before the
  client read it (#1458).
- `nanocached-proxy`: the replica legs of an expiring (`ttl=0`) `y` batch,
  sent once the primaries have answered, listed a key twice in an
  address's frame when two of its remaining owner ranks shared that
  address (replication 3 or more, two roster names on one IP:port, as
  right after a same-address restart while the old entry is still
  registered). The frame was up to twice the needed size and could cross
  the node's frame limit for a large batch. Each key is now listed once
  per address (#1515).
- `nanocached-proxy`: a request's in-flight bytes were held by the reply
  queued for its client, so when the client's writer ended early (a write
  error or timeout) the queue was dropped and every queued request's
  charge was released while its driver, and the frames waiting in the
  backend queues, still held the same keys and values. A client that
  pipelined many large writes and reset its connection after the first
  reply let new connections admit more than `--max-in-flight-bytes`
  allows, by up to the 256 frames each backend queue holds. The driver
  now holds a share of the charge too, and the bytes are free once both
  the reply has been written (or dropped) and the driver has finished
  (#1488).
- `nanocached-proxy`: a node refuses a request it will not run (an old
  node that does not know a command the proxy sent, or a frame over its
  size limit) with the untagged `En\n` and then closes the connection, but
  the proxy only recognised a tagged `E <tag>` as a refusal. Against a real
  node the `En` was read as a malformed reply: the request ended as an
  unknown outcome (the fatal `E` and a close for a client that asked for
  `R`) and the backend connection was poisoned. The `R` that a refused
  expiring touch, `i`, `k` or `x` is meant to get therefore came only from
  the test mock. An untagged `En` on a backend connection is now the
  refusal of the oldest request waiting for a reply, answered as such
  (`R` for those four), and the close that follows is an ordinary close of
  the shared connection: requests reserved behind it fail as lost replies
  do and the next request redials (#1487).
- `nanocached-proxy`: when two roster names shared one address (a node
  restarted on the same IP:port under a new name while its old entry was
  still registered), an `o` batch put each key into that address's
  sub-frame once per owner rank, so the frame carried every key and value
  twice and could grow to twice the client's frame. Past about 512 KiB the
  node answered `En` and closed, which poisoned the shared backend
  connection for every other client and left the batch's keys answered
  `W`, because the retry built the same frame. Each key is now filed once
  per address, in the first pass and in the retry, keeping the primary
  flag of its best-ranked owner; a `y` batch without `G` or an expiry
  had the same duplicate and gets the same fix (#1486).
- `nanocached-node`: `--port 0` together with `--discovery` was accepted.
  The node registered port 0, which discovery refuses, so it served on the
  port the kernel gave it but never joined, and the only sign was a
  rejected registration logged on every retry. The combination now exits
  at start-up with a message saying that the node must register the port
  it listens on. `--port 0` without `--discovery` is unchanged (#1492).
- `nanocached-node` (built with `--features trace`, the nightly chaos
  build): a peer token whose ninth byte fell inside a multi-byte
  character panicked the handoff trace line, which cut the token at eight
  bytes. A registrant holding the secret could register such a token, and
  the panic landed in the forward drainer, the decommission, the
  re-replication or the migration task; one in the decommission was
  silent and left the node up. The trace now cuts at eight characters.
  Separately, `NANOCACHED_TRACE_PREFIX` set but empty traced every key,
  because every key starts with the empty string; an empty value (or an
  empty entry in the list) now selects nothing, as an unset variable does
  (#1489).
- `nanocached-node`, `nanocached-proxy`, `nanocached-discovery`: after a
  refused request, the drain that half-closes and reads what the client is
  still sending was bounded by its one-second window only for the read;
  the half-close itself was awaited outside it. Over TLS the half-close
  first flushes the pending records, so a client that stopped reading
  with the send buffer full parked the connection task there for good,
  holding its connection permit and its per-IP permit. The half-close is
  now inside the window, so the whole drain ends after one second at the
  latest (#1483).
- `nanocached-node` (simulation only, no change to the node): the scenario
  for a re-replication window write mirrored to a node a later join
  displaced (#973) asserted that some of its keys reached the promoted node
  before the join, not all of them, and its wait loop gave up silently
  after 15 s, so a partial copy still passed with the remaining keys
  proving nothing. It now requires every key to have reached the node and
  fails with the count when the wait runs out (#1537).
- `nanocached-node`: a write forwarded to a joiner or an entrant (`S`/`s`
  or `U`) kept the relative TTL it had when it was made, however long it
  then waited in the forward queue behind a slow target (up to 10 s per
  attempt). The target held the value, or an already expired short-lived
  counter, for that long past the primary's expiry. The TTL is now what is
  left at the moment of each send; one that ran out while the write waited
  goes out as `0`, which expires the copy at once and still replaces an
  older value the target held (#1534).
- `nanocached-node`: the starting rings a re-replication pass takes over
  from the passes it superseded had no bound and no de-duplication. Every
  pass aborted before it finished added one ring, and a pass checks each
  key against each of them (an ownership test and a ranking per ring), so a
  run of ring changes faster than the passes complete made every pass
  slower than the last, and less likely to finish, while all the rings were
  held. Rings with the same members are now kept once, and beyond eight the
  two oldest are folded into one that keeps the sender condition and
  targets every other owner of the key; the cost is a repeated put-if-absent
  to an owner that already has the key (#1606).
- `nanocached-node`: a re-replication pass superseded by a second eviction
  no longer forgets the first eviction's keys. The new pass healed only the
  owners the second change promoted, so the keys the first change promoted
  new owners for, and the aborted pass had not reached, stayed at one copy
  at R=2 until they were rewritten or the ring moved them again (a
  held-pass reproduction left 28 of 168 pairs unsent). The new pass now
  also heals from the rings the aborted pass had not finished from; the
  sends are put-if-absent, so repeating a delivered key is harmless
  (#1522).
- `nanocached-node`: the decommission drain no longer spends its budget on
  a survivor that is dead but still listed by discovery. Each key bound for
  such a node cost three refused dials and their backoffs (about 0.3 s), so
  after a few dozen keys the budget was gone and every later key, including
  those whose entrant was alive, was counted as left behind and never
  sent. An entrant that fails all attempts on a key is now skipped for 30 s
  (as the re-replication pass already did) and the deadline is also checked
  between the attempts on one key (#1521).
- `nanocached-proxy`: after a successful `INCR`, `DECR` or compare-and-set
  the proxy sent the result to the key's other owners as a plain write,
  including, when two roster names shared one address (a node restarted at
  the same address while its old name had not timed out), the primary's own
  address. The node that had just evaluated the command was then written
  its result again as a later, unordered `Set`, which could overwrite the
  value a concurrent writer had left there in between. The result now goes
  only to the distinct addresses other than the primary's (#1524).

## [0.6.2] - 2026-11-03

### Fixed

- `nanocached-proxy`: the architecture and SDK documentation said a proxy
  serialises the writes of one key, so that routing through it removes the
  disagreement between owners that concurrent same-key writes leave behind
  with direct clients. It never did: a write is sent to the owners
  concurrently and nothing orders two requests' sends across owners. The
  documentation now says so and lists the proxy under the same accepted
  behaviour as the SDKs; through one proxy in front of a 2-node,
  2-replica cluster, 24 connections writing one key for 6,000 rounds left
  8 and 57 rounds with the owners disagreeing in two runs (16 connections
  for 3,000 rounds: 2; 8 for 300: none). The code is unchanged: ordering
  the sends would take a per-key lock on every write (#1317).
- `nanocached-proxy`: the backend writer never flushed, so over TLS the tail
  of a large request could stay inside rustls (`write_all` returns once the
  plaintext is accepted, and nothing polls the stream for writing
  afterwards) while the node waited for the rest: the reply never came, the
  reader's timeout poisoned the connection, and every request on it failed;
  an `incr` or `cas` caught in the stuck tail reported an unknown outcome
  though the node never saw the frame. The write is now flushed inside the
  same timeout. A 400 KiB `S` over TLS to a node with a 4 KiB receive buffer
  that drains slowly used to reach it incomplete and end in a read timeout
  (about 359,500 of 409,616 bytes arrived) and now arrives whole and is answered.
  Plain TCP was not affected (#1316).
- `nanocached-proxy`: the connection-level log lines (`accept failed`, a
  failed or timed-out TLS handshake, `connection error from <peer>`) were
  written once per connection with no bound, and each is reachable without
  authenticating: a flood of short connections within the connection caps
  produced thousands of lines a second, and `eprintln!` is a blocking write
  on a runtime worker, so a log sink that pushed back stalled the accept
  loop and the backend tasks with it. They now share the node's and
  discovery's limiter: 50 lines a second, the rest counted and reported in
  one `WARN <n> more connection log lines (not logged individually)` line
  ahead of the next one written. 3,000 plaintext connections to a TLS proxy
  used to write 3,000 lines in half a second and now write 50; 3,000
  connections that send 3 bytes and reset used to write 2,684 and now write
  50. A reset is still logged, within the same budget (#1318).
- `nanocached-node`: an `M` frame's roster-entry header (`<name-len> <addr-len>`) was searched for its newline from the start of the entry to the end of the buffer on every read, with nothing bounding its length but the 1 MiB frame limit, so a sender that never ended the header and added one byte at a time cost the node the whole buffered roster per byte: one such connection took most of the thread (sequential `g` on another connection fell from 32,574 to 2,721 req/s with one attacker and 557 req/s with four; about 2.4 s of CPU for 10,000 trickled bytes behind a 600 KB prefix, 4.6 s for 20,000). An entry header is a short line (at most 64 bytes, the bound the heartbeat ack's roster lines already use), so the search now looks that far and a header with no newline within it is refused and the connection closed. The same trickle now ends at the 65th header byte with no CPU use, and `g` stays at 29,000 to 33,000 req/s with 0, 1 and 4 such connections (#1313).
- `nanocached-node`: an `M` frame kept a 32-byte span per roster entry across reads, and its `joined_count` was bounded only by the frame size, so a connection that sent about 1 MB of the smallest entries (`1 1\nab`) and held the socket open cost the node about 6 MiB (166,000 spans, about 8 MB of vector capacity) while `--max-in-flight-bytes` was charged its 1 MiB receive buffer: 100 such connections took the node to 622 MiB RSS, against 44 MiB for 100 connections holding an incomplete `s` frame of the same size. The parse now remembers only a position and an entry count and reads the entries again once the whole roster has arrived, and a `joined_count` above the 65,536 entries discovery's registry can hold is refused at the header. The 100-connection case is now refused at the header (3 MiB), and 100 connections holding a roster of the largest size (65,536 entries, 393 KB) without its last entry take 44 MiB, the same as the control (252 MiB before) (#1314).
- `nanocached-node`: two connections pipelining requests behind each other waited for each other for the full 10 s when receive buffers pinned the whole `--max-in-flight-bytes` budget (two ordinary clients at the 1 MiB minimum, about 270 proxy backend connections with 1 MiB buffers at the default 256 MiB): a reply or multi-key frame charge found nothing left, waited for a byte, and the only bytes there were were the other connection's receive buffer, which is released after every reply that connection has buffered. One connection was closed with "in-flight byte budget exhausted while answering", the other answered at 10.0 s (a 600,000-byte store with a get behind it: `S`, then nothing for 10.0 s, then EOF). A holder that pins a buffer itself now takes a node-wide single-slot overdraft token in that situation and answers uncharged, one at a time, a frame keeping the token for its reply; it still waits at most `WRITE_TIMEOUT` for the token or for a freed byte. The overshoot is one frame or reply: by the budget's own accounting at most `--max-in-flight-bytes` (1,048,576 at the minimum), and in memory at most a single 1 MiB frame of one-byte keys, 349,525 keys at 256 bytes (89,478,400), the same figure a frame costing more than the budget has always run with. A connection with no buffer charged still waits, so 200 connections that never read a 1 MB reply still peak at 9 MiB of RSS with the budget fully pinned, not 204 MiB (#1315).
- `nanocached-discovery`: when every node stopped reaching discovery for longer than the liveness timeout (a partition between discovery and the whole fleet, with discovery itself sweeping normally), each node was evicted on its own tick, and when the path healed each one announced itself and was answered `G`, so every node dropped its cache and joined again: the whole cache was cleared. `G` says the cluster went on without the node and took writes it does not have, which needs a node that stayed. A `P` from an evicted node is now answered `G` only if some node has been `Joined` continuously since before that node was evicted (`NodeInfo` records when it became `Joined`); otherwise it registers as it announces. A node evicted alone, with the others alive and heartbeating, still gets `G`. Three nodes at R=2 and 40 keys, every heartbeat held for 40 s: 80 of 80 copies lost before, none after, whether the nodes were cut off together or 4 s apart and healed 7 s apart (#1311).
- `nanocached-discovery`: the first sweep after discovery itself had been frozen (SIGSTOP, a paused VM) for longer than half the liveness timeout still evicted every node whose last heartbeat was older than that, which was all of them, though none had been silent: only the `G` answer was suppressed for them. `L` then answered an empty roster until the nodes announced themselves again (up to the 5 s heartbeat interval), every heartbeat connection was closed ("heartbeat from a node that has not joined"), and a join in progress was abandoned. A stalled sweep tick now evicts nothing and gives every `Joined` node and every proxy a fresh liveness window; one that really is gone is dropped a liveness timeout later. With `--liveness-timeout 8`, three nodes heartbeating every 2 s and discovery stopped for 12 s: `L` answered `N 0 2` 0.26 s after the resume, with three evictions, before; the roster stayed `N 3 2` and nothing was evicted after (#1312).
- `nanocached-discovery`: several log lines an unauthenticated peer can trigger at will were still written one per request, bypassing the rate limit added in 0.6.1, and `eprintln!` blocks the single-threaded runtime when the log sink is slow. They now go through the limiter like the rest: the wrong-token announce rejection (3,000 `P` gave 3,000 lines), the three ignored-`C` reports (20,000 invalid `C` pipelined on one connection gave 20,000 lines; the connection stays open and answers `A` each time), the heartbeat replication-factor mismatch warning (alternating two wrong factors 20,000 times gave 20,000), the `INFO node registered` line of a `J` (3,000 connect, `J`, leave gave 3,000 lines) and the two "busy response" failure lines of `infra::reject_over_limit` (3,000 connections past the per-IP cap that reset at once gave 2,333 lines in 1.4 s, 35 after). `reject_over_limit`, shared with the node, takes the caller's connection log as a parameter, and the node's two call sites pass its own. Lines past the budget (50 a second per kind) are counted and reported in one summary line (#1319).
- `tools/conformance` and `tests/e2e`: the watchdog of the five conformance runners (`run.sh`, `scenarios.sh`, `scenarios_dynamic.sh`, `member.sh`, `replica.sh`) was not killed when the script ended, so after `exit 1`, `exit 2` or Ctrl-C it fired WATCHDOG seconds later and ran `docker rm -f` and `docker network rm` for the run's tag again, which removes a later run that reuses the tag (CI uses `RUN=ci`); with a stub `docker` and `WATCHDOG=3` the cleanup ran 3 s after the script had exited, and now does not. The watchdog is stopped by the cleanup that the EXIT trap runs. Those scripts also waited with `wait $(jobs -p | grep -v "^$WD$")`, which expands to a bare `wait` once every client job has been reaped, i.e. a wait for the watchdog: a reaped client job made it block for 4 s with a 4 s stand-in watchdog, and now returns at once (a `wait_clients` helper waits for each job but the watchdog). Their `docker ps --filter name=$P-` was an unanchored regular expression and is now `name=^/$P-`, as in `tests/e2e`. In `scalein.sh`, `proxydrain.sh`, `restart.sh`, `proxykill.sh` and `freshjoin.sh`, `docker wait $P-load` had no bound and the scripts had no EXIT trap, so a load container that never finished hung the run and Ctrl-C left the `nsi-*` / `npd-*` containers behind; the wait is now bounded by `LOAD_SECS + 60` s (a timeout is a FAIL) and `cleanup` runs on exit. The conformance scripts are now linted by the `e2e-scripts` CI job (`bash -n` and shellcheck), and the findings that surfaced (SC2206, SC2034, SC2016) are fixed (#1339).
- `ci`: four hardening fixes in the release pipeline. The `adapter-npm` and `adapter-maven` jobs of `release-sdk.yaml` expanded the tag-derived adapter name and version straight into `run:` scripts, and `git check-ref-format 'refs/tags/adapter/keyv/v1";id${IFS}x;"'` accepts that tag, so a tag name could carry shell syntax into a job holding `id-token: write`; the resolve step now accepts only an adapter name the job releases and a version matching `^[0-9]+\.[0-9]+\.[0-9]+(-[A-Za-z0-9.]+)?$` (the injection tag and 11 other malformed tags are rejected, the valid ones pass), and later steps read the values from `env:`; the NuGet API key of the two `dotnet nuget push` steps is passed the same way. `publish.yaml` asked per matrix job whether the commit is the tip of `main`, so if `main` advanced between the first and the last of the three image builds, `:main` pointed at the commit for one image and only `:sha-<commit>` existed for the others until the next green CI run; a first `tip` job now asks once and hands the answer to all three. `dependency-audit.yaml` installed `govulncheck@latest`, the only unpinned tool, and now installs `v1.9.0`. `tools/release-all.sh` only checked `git diff --quiet HEAD`, so it passed with unpushed commits and untracked files and never looked at CI, and a tag push could publish a commit that is not on a branch; it now requires a clean tree including untracked files, HEAD equal to a freshly fetched `origin/main` (a release already started at HEAD may be resumed after `main` has moved on) and a completed successful `ci.yaml` push run for HEAD (#1340).
- `nanocached-node`: `report_complete`, the `C` frame a joiner-driving node sends to discovery, was the one outbound write that did not flush, so over TLS it could return with the tail of the frame still held in rustls (a full socket buffer) and the ack be waited for until the 10 s timeout. It now flushes inside the same timeout like every other outbound write. A `C` is about 100 bytes written on a fresh connection, so this cannot be made to fail in practice (no test fails before the change); it is the same class as the proxy backend writer (#1331).
- `nanocached-proxy`: a touch with `ttl=0` that the node refused with `W` (the ring was still stale after the proxy's one refresh) or `E` was reported as an unknown outcome, so a client that had declared the retryable-error capability got the fatal `E` and a closed connection instead of `R`. The proxy does not re-send a `ttl=0` touch whose frame may have reached the node, but a `W` or `E` is a refusal: nothing was expired, and `i`, `k` and `x` already treat it as retryable. Both the first answer and the answer to the retry are now `R` and the connection stays open; a node that answered `W` twice (or `W`, then `E`) to a `t 0 3 0` used to give `E`, and now gives `R` with the key untouched and the next attempt answered normally. The proxy's module documentation also said it had no per-IP cap; it has had `--max-connections-per-ip` (default 256) since 0.4.3, and the documentation now says so (#1337).
- `nanocached-proxy`: a 1 MiB `m` or `o` of one-byte keys cost the proxy about 350,000 (`m`) or 175,000 (`o`) heap allocations, one `String` per key for the length fields of the frame it sends the node and, for `m`, one more per hit for the client's reply header, and every client read went through a 4 KiB stack buffer and a copy into the frame buffer (256 reads for 1 MiB). The length fields are now written into one `String`, and the read goes straight into the connection's receive buffer, no further than the room already charged to the in-flight budgets (nothing about what a frame is charged changes). Through a proxy to one node, with 2 connections each sending a 1 MiB frame back to back (release build, 3 runs each): `m` took 54.3 ms of proxy CPU per request and 11.5 requests/s before and 42.8 ms and 13.3/s after, with 699,298 allocations a request down to 226; `o` took 35.5 ms and 31.1 ms (175,000 allocations down to 223). 100-byte `g` on 16 connections is unchanged (0.067 ms/request, 24.1 allocations). Reading more per call exposed that a header still arriving, which outgrows the free 64 KiB, only took the largest frame's worth in one step when a 4 KiB-aligned read happened to leave exactly 64 KiB in the buffer; it now does so whenever the next doubling would pass 64 KiB, which is what the code's comment already said. Proxy RSS in the `m` run was 479 MiB, up from 463 MiB; the cause was not established (#1338).
- `nanocached-discovery`: `--liveness-timeout` was accepted down to 6 s although a node heartbeats every 5 s and the stall guard treats a sweep gap over half the window as a pause of discovery. With 6 to 10 s, one lost heartbeat, or a pause of discovery of 1 to 3 s that the guard does not recognise, evicted healthy nodes, which then returned to a `G` answer and dropped their caches. The minimum is now three node heartbeats (15 s, derived from the heartbeat interval), and a smaller value is refused at startup with a message that names the interval; the default is unchanged. A unit test fails if the node's interval and discovery's copy of it drift apart (#1335).
- `nanocached-discovery`: a sweep task that panicked on every pass was respawned at once, with no pause (the interval's first tick is immediate), so it became a hot loop printing a line with `eprintln!` each time; the respawn now waits 1 s, doubling to 30 s while it keeps failing (and starting over after a run of a minute), and its lines go through a limiter. The two `INFO node announced` lines a `P` writes (a re-registration, and the answer `G` to a node evicted earlier) were printed once per connection, so a peer looping `P` with `G` for a departed name wrote one line each time: 401 lines for 401 connections before, 50 or fewer plus one summary line (`INFO <n> more node announces (not logged individually)`) after. The module documentation also said that every command other than `L` works during the startup grace and did not describe `V`, `Y`, `Z` or `Q`; it now lists them, and says that `T` and `Q` are answered `B` and `H` gets an ack without the roster in the grace (#1336).
- `nanocached-node`: a node that discovery had evicted (cut off from it for longer than the liveness timeout) and that then received SIGTERM acted on the `G` that answered its next heartbeat `P` during the drain: it dropped its whole cache and sent `J`, starting a join that was abandoned seconds later, and the drain kept retrying a roster fetch that could not succeed (discovery lists no such node) until `--drain-timeout` ran out. `G` was refused only once the drain's roster fetch had succeeded (`leaving`); the fetch is retried for a promoted node, so for an evicted one that never happened. The drain now counts from the shutdown signal: `G` is not acted on, and the roster fetch stops retrying once discovery has said the node is evicted, so the node sends its `V` and exits. In a test node holding a key, cut off from discovery, sent SIGTERM and then healed with discovery answering `P` with `G`, the key was gone and a second `J` had been sent before; the key is kept, no `J` follows and the `V` goes out after (#1333).
- `ci`: the jobs that publish to Maven Central (`java` and `adapter-maven` in `release-sdk.yaml`) now run in a `release` environment that holds the Maven Central credentials and the signing key. The environment needs a reviewer's approval and accepts only the `sdk/*/v*` and `adapter/*/v*` tags, and a ruleset restricts who can create, move or delete the `sdk/**`, `adapter/**` and `server/**` tags, so being able to push a tag no longer runs a modified workflow with those credentials (#1341).

## [0.6.1] - 2026-11-02

### Fixed

- `nanocached-node`: two replies whose values each exceeded what `--max-in-flight-bytes` had free waited for each other for the full 10 s and were both closed with "in-flight byte budget exhausted while answering": a reply asked for the budget less what its own connection held, which could only be satisfied once the other connection's receive buffer and reply-phase frame charge were gone, and those are only gone once that reply has been written. A reply now asks for what the budget has left after every connection's receive buffer and the 64 bytes per key a multi-key reply keeps charged while it is written (that remainder joins the node-wide tally the receive buffers already had), the same clamp a multi-key frame got for its own version of this. Two `m` replies of 1.2 MB against a 1 MiB budget, each on a connection pinning a 64 KiB buffer, used to hit the timeout and are now served one after the other in well under a second (#1264).
- `nanocached-node`: two multi-key frames that each cost more than `--max-in-flight-bytes` (250,000 keys at the 64 MiB setting, 350,000 at any setting; 256 bytes per key) waited for each other's receive buffers for the full 10 s and were both closed with "in-flight byte budget exhausted": a frame asked for the budget less its own buffer, so it could only be served once every other connection's buffer was gone, and a buffer is only gone once its frame has been served. A frame now asks for what the budget has left after every connection's receive buffer (tracked node-wide), so it is always satisfiable once the other frames and replies are done. Two 40,000-key frames against a 1 MiB budget, each already holding its buffer's charge, used to hit the timeout and are now both served in well under a second (#1262).
- `nanocached-node`: a `k` or `x` frame with a digest condition re-hashed the whole stored value with SHA-256 on the cache actor every time, so a 55-byte frame against a 1 MiB value cost about 0.5 ms of actor time (487 us measured in a release build) and a few thousand a second kept every other client waiting. The digest of a value of 4 KiB or more is now kept after the first condition (348 ns per frame afterwards), dropped with the value on any write, removal or eviction, and charged to `--max-memory` (the key plus 128 bytes) while it is kept (#1259).
- `nanocached-node`: an `o` (multi-set) frame held its whole per-key working charge (288 bytes per key) until its two-bytes-per-key ack had been written, and `o` and `y` (batch touch) held it across the waits for room in a forward queue. A client that pipelined `o` frames and did not read the acks kept 28.8 MB of `--max-in-flight-bytes` per 100,000-key frame for up to 10 s per connection (29.8 MB held with the ack write blocked in a test, 1.8 MB now), starving other connections' buffers and replies. The charge is now narrowed in steps, as `m`'s is: after the forward batches are built to what the waiting pushes still hold (nothing when no key is forwarded), and before the ack write to the ack's own size (#1243).
- `nanocached-proxy`: the `L` roster parser refused a roster of more than
  4096 nodes, while discovery holds up to 65,536 and the node and every
  SDK accept as many, so above that size the proxy alone failed every
  refresh and kept routing on its last good ring. The bound is now the
  fleet's 65,536 (#1246).
- `nanocached-proxy`: with one discovery replica black-holed (accepting
  connections and never answering), every refresh cycle spent up to
  `UPSTREAM_IO_TIMEOUT` (5 s) in the announce to it without reading
  forced-refresh requests, so the roster refresh a `W` asks for before it
  retries waited for the announce to time out, up to about 5 s instead of
  the usual at most 1 s. The announce now runs alongside the wait for the
  next cycle (and through the minimum interval between forced fetches), so
  a refresh request is served at once; an announce still pending when the
  cycle ends is dropped, which also keeps one from landing after the
  shutdown's deregistration. (#1241)
- `nanocached-proxy`: when a source IP's share of the parked-frame pool held
  one frame but not two, a second request could be refused at once (`B`,
  or `R` for a retry-capable client) although the first was already
  admitted. The share of in-flight bytes the second request had just
  released is handed to the first one's waiter, which has not run yet and
  so still holds its parked bytes; the second request asked for the pool in
  the same poll and found it full. The refusal now waits one turn of the
  scheduler and looks again, at the in-flight budgets as well, so the
  second request waits behind the first. Two 900 KB uploads from one IP
  against a 256 KiB share: 26 of 240 were answered `B` before (multi-thread
  runtime), none after. A pool that is really full still refuses at once.
  (#1218)
- `nanocached-node`: a client trickling a large frame into a receive buffer holding between 32 KiB and 64 KiB made the node copy that buffer twice on every read (about 50 KB of memcpy per byte received; 3,000 one-byte writes gave 1,735 rebuilds in a debug test). The buffer is rebuilt to release memory, the next read doubled it back over the 64 KiB threshold, and the read after that rebuilt it again. A buffer over the threshold is now rebuilt only when it is mostly slack (`capacity > 2 * len + 64 KiB`), and the receive charge still goes only after a rebuild (#1204).
- `nanocached-discovery`: remembering a departed node (an eviction, a `V`, an
  abandoned join) scanned the whole departed table, up to 4,096 names, on
  every call, so a sweep that expired many nodes at once held the
  single-threaded runtime for seconds (3.3 s for 65,536 consecutive
  evictions on a release build, with no connection served meanwhile). The
  table now keeps its names in time order and prunes and evicts from the
  front, so each call costs constant time on average; 65,536 evictions take
  12 ms (#1201).
- `nanocached-proxy`: a shared backend connection whose writer had left on
  a write error or write timeout went on accepting requests until its
  reader finished, up to `UPSTREAM_IO_TIMEOUT` (5 s) later. The queue's
  receiver lived until the reader was done, so a request sent in the
  meantime was queued behind nobody, and one already queued waited for the
  reader's own timeout (which starts late when the node answered the
  previous request late) before failing. The writer now closes the queue
  when it leaves and drops what was in it: the queued requests, never
  written, fail at once as not sent and are retried, and the next request
  redials. A request queued behind a stalled write failed after 906 ms
  with a 600 ms I/O timeout (the reader's 900 ms) and now fails at the
  writer's 600 ms. (#1191)
- `nanocached-node`: when a join's transfer failed (the joiner unreachable
  after three attempts, an abort, or a failed write of the `M` ack), the
  writes already queued for forwarding to that joiner were not dropped, so
  each kept being sent to a dead address (up to 10 s apiece, with up to
  64 MiB held), and to whichever process later took the address. They are
  now revoked when the unfinished handoff is dropped, as they already were
  for an abandon, an eviction or a replacement (#1185).
- `nanocached-node`: a handoff tombstone was charged to `--max-memory` for its key bytes only, although each one also holds a map slot, a queue item and two allocation headers (about 250 B), the per-entry cost a `migrated` mark has always been charged. A full set of 65,536 tombstones (a join or drain window with many relayed deletes) held about 16 MiB the limit did not count. They are now charged the same way (#1179).
- `nanocached-proxy`: a large frame's receive buffer was shrunk and
  allocated again on every read until 64 KiB of its body had arrived. With
  the header in, the buffer is sized to the whole frame and charged in one
  step, but the next read left it with more capacity than 64 KiB and less
  content than 64 KiB, which the drained-buffer check took for an emptied
  buffer: it was copied down, its charge given back, and the next iteration
  allocated and charged the whole frame again at the back of the budgets'
  queues. A 1 MB `S` went through 17 allocations and charges (about 16
  malloc/free pairs and semaphore rounds of the frame's length, each losing
  the connection its place in line); it now takes 2. A buffer already
  grown to the frame it is filling is no longer shrunk. (#1176)
- `nanocached-node`: the roster fetch a draining node (and eviction-triggered
  re-replication) uses accepted at most 4,096 entries, while discovery's
  registry holds up to 65,536 and returns all of them. Above 4,096
  registered nodes every fetch failed with "bad T response", so a draining
  node logged "leaving without a handoff" and exited without handing off
  its keys. The fetch now uses the same 65,536 limit as the heartbeat ack
  (#1175).
- `nanocached-node`: the `y` (batch touch) header parser collected every token after the key lengths into a vector, so a header of about 1 MiB of extra tokens allocated 8 MB for one parse before being rejected. At most three tokens (`[ttl] [G] [tag]`) are valid, so it now collects four and rejects the rest, as `t` does (#1174).
- `nanocached-node`: a draining node stopped heartbeating the moment SIGTERM
  started the decommission and sent its leave only after the whole handoff,
  so a handoff longer than discovery's liveness timeout (15 s by default;
  an estimated 50,000 keys or more per node on a LAN) had the node evicted
  halfway through. Survivors adopted a roster without it, clients wrote
  straight to the new owner, and the drain's unconditional `U`s then
  overwrote those acknowledged writes with the old values: with two nodes at
  R=1 and 1.2 million keys, 141 of 1,000 sampled keys read as missing during
  the drain and all 141 came back with their old value after it. The node
  now heartbeats through the handoff (without adopting the rosters the acks
  carry) and stops, waiting for the heartbeat tasks to exit, right before
  the leave, so no heartbeat can re-register it afterwards (#1158).
- `nanocached-node`: a client that sent `m` or `y` frames and did not read
  the replies held memory outside `--max-in-flight-bytes`. The frame's
  per-key charge was released before the reply was written, and the reply
  was charged only for its values, but the reply's entries (40 bytes a key
  for a miss as well as a hit), the key hashes and the encoded copy stayed
  allocated for the whole write — up to 10 seconds, or until the connection
  closed. A 1 MiB frame of one-byte keys is about 350,000 keys, so about
  20 MB per connection that the budget did not see; 100 connections
  pipelining 50,000-key frames took the process from 6 MB to 335 MB of
  resident memory while the budget showed 18.5 MB held. The reply's entries
  and encoded copy (64 bytes a key) now stay charged until the write is
  done, and the hashes and wrong-node flags are dropped before it
  (#1159).
- `nanocached-node`: a write waiting in a forward queue (and a namespace name
  held for a handoff's pending clears) was a set of slices of the receive
  buffer it was parsed from, and a slice keeps the buffer's whole allocation
  alive, while the 64 MiB queue bound counted only the key and value lengths.
  After one large frame on a connection (a `G` for a long missing key, say),
  each small `S` behind it queued about a frame's worth of memory the bound
  never saw: with the forward target not answering, 600 such writes grew a
  node by 530 MB, so a client could push the node past its memory limit. A
  write is now copied into allocations of its own when it enters the queue
  (#1160).
- `nanocached-node`: a forward to a handoff target that had died but was
  still in the roster wrote two WARN lines per forwarded write, and
  re-replication wrote three per key it tried to send to such a target and
  redialled it for every key. Each line is a synchronous stderr write, so
  200,000 writes against a killed joiner produced 400,003 lines (47 MB) and
  took 3.5 times as long, and a re-replication toward a killed peer wrote
  183,741 lines for 61,248 keys. The first failure against a target is
  still written in full; repeats are limited to one line per 10 seconds
  with a count of the rest. Re-replication now skips a target's remaining
  keys for 30 seconds once one key has used up every attempt (#1161).
- `nanocached-proxy`: a replica leg of a write that failed or was refused
  logged a `WARN` line of its own, so with a node down one `o` or `y` wrote
  a line for every key that node held a copy of: a 200-key `o` against one
  dead node wrote 109 lines, and a 1 MiB frame holds about 260,000
  one-byte keys. `eprintln!` is a blocking write under the stderr lock, so a
  backed-up log pipe stalled the proxy's workers exactly while a node was
  failing. A multi-key request now writes one line for its failed legs (with
  their count and the first reason) and one for the refused ones, and all
  replica-leg warnings, single-key writes and touches included, go through
  a limiter of 5 lines per second that reports how many it dropped.
  `nanocached_proxy_replica_refusals_total` still counts every leg (#1162).
- `nanocached-node`: a connection's receive-buffer charge against
  `--max-in-flight-bytes` was released as soon as the buffer's reported
  capacity fell to the free 64 KiB, but after a large frame that reported
  capacity is only the tail of the allocation the frame was read into — the
  whole allocation stayed in memory until the connection's next growth or
  its close. An idle connection could so hold about a frame's worth (up to
  1 MiB) outside the budget, 30 connections about 30 MiB with a 1 MiB
  budget. The buffer is now rebuilt before the charge is released, so the
  old allocation goes with it (#1145; a regression in 0.6.0's #1113 change).
- `nanocached-discovery`: the limit on new registrations from one source
  was a fixed gap of one every 2 seconds, and 0.6.0 made an IPv6 source
  count per /64 prefix. A fleet that shares a source — nodes behind one NAT
  address, or every node of one AWS VPC IPv6 subnet, which is a /64 — could
  therefore re-register only one node per 2 seconds after a discovery
  restart or a partition, so the startup grace (one liveness timeout, 15 s
  by default) ended with a partial registry and the first join ran against
  it; 10 nodes from one source took 27 s to all get in and `L` after the
  grace listed 5. The limit is now a burst of 64 new registrations per
  source, refilled one every 2 seconds (#1148).
- `nanocached-proxy`: one client address could take the proxy far past its
  in-flight budget with large batched requests. A fully received `m`, `o`
  or `y` frame was parsed into its per-key lists (32 bytes a key, 64 for
  `o`) before it waited for admission and was charged for them only once
  admitted, so a connection parked at the budget held about 13 MB for a
  1 MiB frame of one-byte keys while being charged about 2 MiB; 40
  connections from one address took the proxy to about 500 MiB. Such a
  frame is now admitted from its header, before the lists exist (#1144).
- `nanocached-proxy`: two connections from one address could stall each
  other for 60 seconds. A connection still receiving a frame over 64 KiB
  holds part of its address's in-flight share as its receive buffer's
  charge, and a request that completed on another connection and cost the
  whole share (a batched read of 64 keys or more on four or more nodes, at
  the defaults) waited for it, while the first connection, finishing its
  frame, queued for the whole share behind that request and kept the charge
  until then. After the 60-second admission wait one of the two was
  answered `B`/`R` with nothing else running. A request now gives back its
  receive buffer's charge before it waits, so it waits only for requests.
  What its connection holds while it waits (its receive buffer, with the
  frame of up to 1 MiB in it) is charged to a second pool of the budget's
  size, with the same quarter per source IP, and a request that would have
  to wait while that pool is full is answered `B`/`R` at once instead of
  after 60 seconds; the proxy's ceiling for request bytes is twice
  `--max-in-flight-bytes` (#1146).
- `nanocached-proxy`: enough large uploads at once from one address could
  deadlock that address's in-flight share for 60 seconds. A request's
  receive buffer was charged in doublings (64 KiB, then 192, 448, 960 KiB,
  and 1.94 MiB for a frame within 4 KiB of 1 MiB), and a connection kept
  every earlier step while it waited for the next, so about 35 to 70
  concurrent uploads of 0.5 to 1 MiB (a fleet behind one NAT writing 1 MiB
  values) each held part of the 64 MiB share, none could finish to give any
  back, and the rest were disconnected when the frame deadline passed. Once
  a frame's header is in, its whole buffer is now charged in a single step
  (and a multi-key header that outgrows the free 64 KiB takes the largest
  frame's worth at once), so uploads queue for the share and take their
  turns (#1147).
- `nanocached-node`, `nanocached-discovery`: a node evicted for missed
  heartbeats (a stopped process, or a cut longer than `--liveness-timeout`)
  re-registered with a plain `P`, went straight back into the ring with the
  cache it held and served the values from before the eviction (and keys
  deleted since), while the reclaim pass on the survivors, no longer owners
  of those keys, deleted the newer copies for good. Discovery now answers a
  `P` carrying the new trailing `G` from a name it has on record as departed
  (the last hour) with `G` instead of registering it; the node answers `W`
  to every key request, clears its cache and joins again with `J`, and the
  owners' handoff fills it (a join's handoff is put-if-absent, so an old
  entry would have won over the newer one, and a deleted key is not in it,
  hence the clear). A restarted discovery has no record and still
  re-registers its nodes at once; so do nodes evicted by a sweep that came
  after discovery itself had not run for more than half the liveness timeout
  (a stopped discovery finds every heartbeat old when it resumes: 3 of 3
  nodes evicted and, without this, all 200 keys gone). An announce without
  the `G` (a node of an earlier version, or one to a standby replica) is
  accepted as before: upgrade discovery before the nodes. R=1, 3 nodes, 200 keys, one node
  stopped 25 s, every key rewritten meanwhile: before, the 56 keys on the
  returned node read the old value 15 s and 190 s later (and the survivors
  dropped their 56 newer copies at the reclaim pass); after, 200 of 200 read
  the new value at both times (#1276).
- `nanocached-node`: a node asked to leave while another node's join was still pending built its drain ring from the whole `T` roster, which lists `Waiting` and `Joining` nodes too, so with a joiner D in it the leaver skipped the keys D would rank above it for (treated as not its own) and sent the keys D would be entrant for to D, which is not in the roster clients route by once the leaver's `V` has abandoned the join. D then re-joined or died with those keys never delivered to the members that own them: 49 of the leaver's 99 keys were missing on the new owners at R=1 and 150 of 197 at R=2 in the simulation (0 without a joiner), permanently if D never re-joined. The drain now keeps only the `T` entries that the published roster (`L`, fetched from the same discovery right after `T`) also lists; no wire change, and `L` withheld (`B`) fails the fetch for that discovery address like `T` withheld (#1282).
- `nanocached-node`: a node asked to leave right after discovery restarted fetched the roster for its drain once, and gave up on the first failure: discovery answers `B` through its startup grace (15 s) and closes the `T` connection of a node it has not seen re-register yet (a heartbeat is up to 5 s away), so the node logged `fetching the roster failed ... leaving without a handoff`, sent `V` and exited with the whole `--drain-timeout` unused. At R=1 every key it owned was lost (99 of 99 on the new owners in the simulation, with the SIGTERM 1 s and 7 s after the restart; 0 missing with the SIGTERM 30 s after). The fetch is now retried every second until the drain deadline when the node was promoted (it was a member, so discovery being unready is transient and its heartbeats re-register it during the drain); `B`, a closed connection, a refused connection and a timeout all retry, and the operator's second signal still ends it at once. A node discovery never promoted still makes one attempt, since discovery closes its `T` for good (#1281).
- `nanocached-node`: over TLS the tail of a large reply could be lost to a client that reads slowly: the node wrote the reply with `write_all` and never flushed, and tokio-rustls reports a write as done once the plaintext is accepted even when ciphertext is still waiting for room in the socket, so the last part sat in the TLS writer until the next write, which on an idle connection never came. A 1,000,000-byte value read 4 KiB at a time with a 4 KiB receive buffer stalled in 2 of 4 runs (947,730 of 1,000,010 bytes, then nothing until the client's timeout), and a 512 KiB reply to such a reader stopped at 491,400 of 524,299 bytes every time in the test that now pins this. Replies are flushed inside the same write timeout, as is every write that is followed by a wait for the peer's answer. The same went for the writes to peers that are followed by a read of the ack (handoff, leave, forwards, roster fetches, authentication). Plain TCP is unchanged. (#1279)
- `nanocached-node`: once the receive buffers and multi-key frame charges of the connections added up to exactly `--max-in-flight-bytes`, every reply and every multi-key frame ran uncharged and all at once, so the budget stopped bounding anything: the room a charge may ask for (the budget less what connections pin) was 0, and a charge clamped to 0 is not waited for at all. A reply or frame with a cost now waits until some byte is released and then takes its usual share of the room, and the connection is closed after 10 s if nothing is, as it was before the clamps of #1262 and #1264. (A connection that pins the whole budget by itself does not wait for bytes only it holds, and the clamp that keeps two oversized requests from waiting for each other is unchanged.) With `--max-in-flight-bytes 1048576`, a 1,000,000-byte value requested by 200 connections that never read, and one more connection holding a 1,047,700-byte receive buffer, the node's resident memory was 195 MiB before and is 9 MiB now, and the waiting connections are closed with the budget error where none was. (#1274)
- `nanocached-node`: the sweep's queue of expired and migrated keys kept its allocation after it was worked off, so one large burst of expiries left the node holding 64 bytes per key of the burst's peak outside `--max-memory` for good (100,000 keys that had expired and been swept left a queue of 131,072 slots, 8 MiB, and the same burst at 500,000 keys left 32 MiB; by arithmetic the default 256 MiB with small entries can reach 128 MiB). The queue is replaced by an empty one as soon as it is drained, and the next pass allocates only for what it finds. (#1280)
- `nanocached-discovery`: the log lines a peer can cause at will were
  written unconditionally: one `WARN connection error` per failed
  connection, one `WARN rejected ...` (and the connection error behind it)
  per refused `T`, join, announce, leave or deregister, one per TLS
  handshake failure and accept failure. A flood of short connections
  within the per-IP cap wrote about 8,000 lines a second (24,526 lines for
  24,525 connections in 3 s, release build), and `eprintln!` blocks the
  runtime thread, so with the log pipe unread discovery stopped answering
  after about 1,100 such connections. These lines now go through the node's
  limiter, 50 lines a second for connections and 50 for rejections, with
  the count of what was dropped in one summary line ahead of the next line
  written: the same flood writes 154 lines for 26,089 connections, and a
  log pipe nobody reads, which stopped discovery within 5 s, no longer
  does in that time (it fills about 150 times slower). A sink that stays
  stalled still blocks the writes eventually (#1285).
- `nanocached-proxy`: a node's reply to a 1 MiB `m` (or `y` with `G`) of
  short keys was refused as "line exceeded its size cap", because the
  proxy read every backend reply header under the 1 MiB request bound while
  an `M` header carries a length token per key: 349,000 one-byte keys (the
  most a frame holds) with two- and three-digit values made a 1,194,009
  byte header. The refusal poisoned the backend connection, the retry
  poisoned every other owner's, and the whole batch came back `W` (no hit
  out of 349,000) with every other request pipelined on those connections
  failing (8 connections incrementing during five such batches saw 10 `E`,
  17 replies cut off by the close and 10 reconnects). An `M` header is now
  read up to 4 MiB, which holds the longest header any frame can be
  answered with (about 3.1 MB), and the line is charged to the request's
  in-flight cost at nine bytes a key; every other reply keeps the 1 MiB
  bound. The same batches now come back with all 349,000 hits, no poisoned
  connection and no failed increment (#1283).
- `nanocached-node`: a value within about 45 bytes of the 1 MiB request limit
  could be stored but never moved. The handoff `U` that join migration,
  decommission drain and re-replication send is the client's `S` plus the
  receiver's 36-byte token and two length fields, and the receiver applied
  the client limit to it, so it answered `En` and closed: a join that had
  such a key to hand over logged `peer did not acknowledge the handed-off
  entry` three times and abandoned (the joiner was not promoted in 40 s),
  and a re-replication sends the same `U` (by code reading, not measured: it
  would write the target off for 30 s over it). The
  frames only another node sends (`U`, `u`, `f`) now get 4 KiB above the
  request limit; client frames keep it. With 8 keys of 1,048,546 bytes on
  one node and a second joining: before, the join was abandoned and the
  joiner held 0 entries after 40 s; after, it was promoted in 2 s holding
  the 5 keys it owns (#1275).

### Changed

- Container images are built from `rust:1.99.0-alpine3.24` and run on
  `alpine:3.24`. Alpine 3.21, the previous base, reached its end of support
  on 2026-11-01, after which its musl, busybox and apk get no security
  fixes; 3.24 is supported until 2028-06-01. Dependabot now watches the
  `Dockerfile` as well (#1196).
- Container images: `:latest` is now the latest release, moved only by the
  release workflow for all three images at once. It used to be rebuilt
  from every `main` commit for `nanocached-node` and `nanocached-discovery`
  but not for `nanocached-proxy`, so after a release the three `:latest`
  images pointed at different code and the quickstarts pulled unreleased
  `main`. Builds of `main` are published as `:main` and `:sha-<commit>` for
  all three images, one publish run at a time (#1149). The release workflow
  moves `:latest` in one step for the three images after all three builds
  have succeeded, and leaves it alone for a pre-release version or when it
  already points at a newer release (#1195). `:main` is put only
  on a build of the commit that is the tip of `main` when the publish runs:
  CI runs for consecutive commits finish in their own order, and a re-run
  of an older commit's CI finishes last of all, so without that check a
  later-finishing run could move `:main` back to an older commit. A build
  of a commit that is no longer the tip gets its `:sha-<commit>` tag only
  (#1165).
- `ci`: the nightly `hostile-conformance` workflow failed every night since the .NET 10 bump, with its 11 .NET cells reporting "no record": the .NET drivers (`tools/conformance/drivers/dotnet/{run,scenario}.sh`) still ran in `mcr.microsoft.com/dotnet/runtime:8.0`, and a `net10.0` app cannot start there ("You must install or update .NET to run this application ... Framework: 'Microsoft.NETCore.App', version '10.0.0'"). They now run in `runtime:10.0`. The Rust drivers' image, `rust:latest` in the build (`build.sh`) and in the run (`run.sh`, `scenario.sh`), is pinned to `rust:1.96` in all three, so a new Rust release cannot change a nightly's result (#1286).
- `tests/e2e`: 14 scripts (`chaos.sh`, `scalein.sh`, `proxydrain.sh`, `steady582.sh`, `joinstale.sh`, `repro582.sh`, `freshjoin.sh`, `restart.sh`, `proxykill.sh`, `reclaim970.sh`, `i91.sh`, `i92.sh`, `i93.sh`, `i96.sh`) cleaned up with `docker ps -aq --filter name=$P-`, and Docker's `name=` filter is an unanchored regex, so every container whose name merely contained the prefix was removed at start and at exit (`bench-probe-zz` matched `nch-`; `st-` matches `test-...` and `last-...`). The filters are now `name=^/$P-`, as `lr.sh` and `hostile/lib.sh` already had. With a decoy container named `decoy-<prefix>-x` next to a real `<prefix>-real`, each script's cleanup used to remove both and now removes only the second (#1287).
- `release-server`: `ghcr.io/nanocached/nanocached-{node,discovery}:latest` pointed at an unreleased `main` build while `nanocached-proxy:latest` pointed at 0.6.0 (checked with `docker buildx imagetools inspect`: the node and discovery images carried no version label, the proxy's digest equalled `:0.6.0`), the leftover of the old publish behaviour: the `latest` job only ran on a release, so nothing could repair the registry in between. The Release server workflow now also has a manual `workflow_dispatch` entry (input `version`, default the newest stable `server/v*` tag) that skips the build, checks that all three `:X.Y.Z` images exist, applies the same "do not move backwards" check and points all three `:latest` tags at that version. The release path (tag push, build, `latest`) is unchanged, and the procedure is in `docs/deployment-operations.html` (#1284).

## [0.6.0] - 2026-11-01

### Fixed

- `verify-staged-join`: the tool's log directory, `$TMPDIR/verify-staged-join-<pid>`,
  had a predictable name and was created with `create_dir_all`, which follows
  a symlink another user planted at that path in a shared `/tmp`, so the
  logs could be written over that user's chosen file. The name now carries a
  random component, the directory is created with mode 0700, and anything
  already at the path (a file, a directory or a symlink) stops the tool with
  an error instead of being written through.
- `nanocached-proxy`: a request waited for the in-flight byte budget with no
  time limit, and `IDLE_TIMEOUT` did not cover that wait. A client that read
  1 MiB replies at about 20 KB/s is never evicted, so five such connections
  pipelining reads held the whole 256 MiB proxy-wide budget and every other
  client's requests waited behind them for as long as they kept dribbling.
  A request that cannot get its bytes within 60 seconds is now answered `R`
  (`B` to a client without the retryable-error capability) and the
  connection goes on, and one source IP may hold at most a quarter of the
  proxy-wide budget (64 MiB by default), so one slow consumer cannot starve
  the rest. Clients behind one NAT or egress IP share that quarter.
- `nanocached-node`: a multi-key read (`m`, or `y` with `G`) kept its per-key
  in-flight charge while it charged its reply's bytes against the same
  budget. A reply that needed more than what was left waited for the
  connection's own permit until `WRITE_TIMEOUT` (10 s) and the connection
  was closed unanswered; with several connections the budget's FIFO made
  every holder wait on another's reply, so under a modest burst of batch
  reads (255 connections × 10,000 hits on the default 256 MiB budget) most
  replies were delayed 10 s and some connections were closed. The per-key
  charge is now released once the reply entries are built, before the reply
  is charged, and a reply charge asks only for what the connection does not
  already hold (its receive buffer's charge), so a connection never waits for
  bytes it holds itself.
- `nanocached-node`, `nanocached-proxy`, `nanocached-discovery`: a `--tls-ca`
  file with no certificate in it (empty, not PEM, or a private key given by
  mistake) built a connector that trusted nothing and the process started;
  every outbound TLS handshake then failed with an unknown-issuer error that
  pointed at the peer. Such a file is now refused at startup with a message
  naming it.
- `nanocached-node`: every accepted connection wrote an `INFO accepted
  connection from …` line and every failed one a `WARN connection error …`
  (or TLS handshake) line, synchronously on the runtime thread, so a
  connection flood within the connection caps produced log volume in
  proportion and a log pipe that pushed back (a slow journald, a full pipe)
  stalled every request behind the writes. Each kind of line is now written
  at most 50 times a second; the rest are counted and reported in one `…
  more connections accepted` or `… more connection errors` summary line
  ahead of the next line written.
- `nanocached-proxy`: a request was charged to the in-flight byte budgets
  only once its frame was fully parsed, so each authenticated connection
  could buffer up to about 1 MiB of a declared frame outside them, bounded
  only by the idle deadline and the connection caps: with the default 1,024
  connections about 1 GiB beside the 256 MiB budget meant to bound the
  proxy's working memory. A receive buffer's growth beyond 64 KiB is now
  charged to the connection's, the source IP's and the proxy's budgets
  before it is allocated, as the node does, and released when the buffer
  shrinks; a connection that cannot get the growth by its frame deadline is
  closed.
- `nanocached-proxy`: a request's admission asked for its whole cost although
  the connection already held part of every budget as its receive buffer's
  charge (a frame over 64 KiB). A request costing the whole budget — a
  batched read of 64 keys or more in front of four or more nodes, or a 100 KB
  `S` on the smallest `--max-in-flight-bytes` — therefore waited for the
  connection's own charge until the admission wait (60 s) and was answered
  `R`/`B`, and again on every resend. The charge also outlived its frame: a
  buffer whose capacity fell to the free threshold when the frame was cut
  from it was not shrunk, so an idle connection kept part of its source IP's
  share until it closed and a neighbour asking for the whole share waited
  for it, with the IP share's queue then closing other connections that
  could not grow their buffer in time. Admission now asks only for what the
  connection does not already hold, and the receive charge is released as
  soon as the buffer holds nothing chargeable.
- `nanocached-proxy`: a batched read (`m`, or `y` with `G`) spread over
  several nodes held up to 16 MiB of values per node while it was
  answered, plus a second copy for the client, but was charged for 16 MiB
  in all, so a few such batches could take a proxy past the 512 MiB the
  deployment guides size it at. The batch is now charged one value per key
  up to 16 MiB for each node in the cluster, and the 16 MiB limit on the
  values in a reply is applied as each node's reply is merged instead of
  after all of them. A large batched read on a cluster of four or more
  nodes now takes a connection's whole 64 MiB in-flight share and runs
  alone, and on a large cluster (sixteen nodes at the default 256 MiB)
  the proxy's whole budget: raise `--max-in-flight-bytes` with the node
  count. The proxy also gives a backend connection's read buffer back after
  a large reply (it kept about 14 MiB per connection after one 16 MiB
  reply).
- `nanocached-proxy`: on four or more nodes a batched read of 64 or more
  keys is charged 64 MiB, the whole of a source IP's in-flight share (a
  quarter of `--max-in-flight-bytes`), so reads from one address, or from
  clients behind one NAT or load balancer, ran one at a time (16
  connections reading 100 keys: about 3,400 requests a second against
  about 12,900 with the budget raised to 4 GiB). The charge is a worst
  case and stays; the behaviour is now documented in the usage text, the
  README and the proxy deployment guide, with the setting that allows more
  at once (`--max-in-flight-bytes` of four times the parallel reads wanted
  times nodes × 16 MiB), and the proxy logs a warning at startup, once,
  when the cluster is large enough for a source IP to fit only one such
  read.
- `nanocached-discovery`: an `M` retry to a ready node that was slow to
  answer kept going after the join it belonged to had been abandoned and its
  `X` sent. A retry that reached the node after that `X` (a no-op there,
  nothing was pending yet) started a handoff to a joiner discovery had
  already dropped, and if that joiner re-registered under the same name the
  occupied slot rejected its new join until the timeout. Each `M` attempt
  now checks that its join is still the pending one, and an abandoned join's
  retry sends an `X` instead. The sweep's abandon also names the join it was
  decided for and leaves a different join that came to occupy the slot in
  the meantime alone.
- `nanocached-discovery`: `--liveness-timeout` took any number. `0` made the
  sweep run every millisecond, evict every node on its first tick and gave a
  restarted server no startup grace; a value at or below the 5 s heartbeat
  interval evicted live nodes between two heartbeats; a very large value
  overflowed the clock arithmetic and crashed. The flag now accepts 6 to
  604800 seconds (7 days) and refuses anything else as a usage error.
- `nanocached-discovery`: the 2 s cooldown on registering a new node name
  was keyed by the raw source address, while the join waiting cap and the
  connection cap fold an IPv6 source to its /64. A sender inside one /64
  rotated source addresses to get a fresh cooldown each time and could
  register forged entries up to the registry limit, which first made
  legitimate joins fail with a too-large roster and then refused legitimate
  announces with `registry is full`. The cooldown is now keyed the same way,
  so a /64 is one source. (#1101)
- `nanocached-discovery`: the ack for the `C` that completed a join was
  written only after the next waiting node's `M` fan-out, which can take up
  to three 10 s attempts against a ready node that is slow to answer, while
  the reporting node waits about 10 s for that ack. The node then logged a
  false "reporting completion … failed" warning and its join-flip
  re-replication waited for the retry. The ack now goes out first and the
  fan-out follows.
- `nanocached-discovery`: a node admitted by `P` while a join was pending (one
  heartbeat-evicted before the join started, healed and re-announcing) was not
  in the roster the join snapshotted at its start, so it received no `M`: its
  copies of the keys the joiner now owns were never handed off, and with
  replication 1 those keys missed on the new owner. Such a node is now added
  to the nodes the join expects a report from and sent the join's own `M`,
  with the same roster and generation the other ready nodes received.
- `nanocached-discovery`: the `M` sends to nodes admitted by `P` during a
  pending join were not bounded like the join's own fan-out. They skipped the
  64-dial limit, were not owned by the join (each could run three 10 s
  attempts on its own), and each copied the whole roster (up to about
  1 MiB) for a `P` of a few dozen bytes, so a sender announcing new names
  during a join grew dials and memory up to the registry limit. They now
  take a permit of the join's dial limit before dialing, share the join's
  one roster, and are aborted when the join is promoted or abandoned. A
  join hands off to at most 64 such nodes; further new names are refused
  with a retry-shortly error until it ends.
- `nanocached-node`: a `/metrics` scrape built and sorted a row for every live
  namespace on the cache task although it renders only the largest 256, so a
  node holding very many namespaces (300,000 took 45 ms) paused every client
  for the sort on each scrape. The cache task now selects the largest 256
  before sorting; the `nanocached_node_namespaces` and
  `nanocached_node_namespaces_unlisted` gauges are unchanged.
- `nanocached-node`: a connection that received a frame over 64 KiB kept the
  in-flight charge for its receive buffer's growth after the frame was cut
  from the buffer, because the charge was released only when the buffer was
  shrunk and a buffer left at or under the threshold by the frame it gave up
  is not. Every persistent connection that had once received a large frame —
  an SDK connection after one large `set` — pinned up to a frame's worth of
  `--max-in-flight-bytes` while idle, until it closed; a few hundred such
  connections could hold the whole default 256 MiB with nothing in flight,
  after which other connections' replies and multi-key frames waited and
  timed out. The charge is now released whenever the buffer holds nothing
  chargeable.
- `nanocached-node`: on an `M`, the count of entries this node will send to
  the joiner (which sizes discovery's migration timeout) hashed every key
  of the snapshot in one go on the runtime thread, about 60 ms per million
  keys on top of the snapshot's 25 ms, so a node holding millions of keys
  served no client and sent no heartbeat for that long (3M keys: 170 to
  200 ms). The count now runs in 2,000-key slices that yield between them;
  the architecture page's pause figure names the two parts.
- `nanocached-node`: a remaining TTL under one second went on the wire as
  `0`: in an INCR reply, in a get-and-touch reply and in a forward or handoff
  of the entry. An SDK replicating an INCR reply read `0` as "no expiry"
  (Python, TypeScript, Rust, .NET) or as "expire now" (Go, Java), so a
  counter's replica could outlive the counter for good, and a forwarded `U`
  carrying `0` was applied as a delete with a tombstone. Remaining TTLs are
  now rounded up to whole seconds; a TTL of exactly `0` (an expiring touch)
  is unchanged.
- `nanocached-node`: the request-size limit was checked against the whole
  receive buffer after each read instead of against one frame. The buffer
  grows by doubling, so once it was past 1 MiB a single read could bring the
  tail of a valid large frame together with the frames pipelined behind it,
  and the node refused the lot as one request over the limit (`En`, connection
  closed) although no frame was over it. Through the proxy, which writes every
  client's frames back to back on a shared backend connection, a value of
  about 650 KiB or more set by one client could trigger it; the proxy then
  dropped that connection and failed the other clients' requests in flight on
  it. The limit is now applied to the frame itself: to the frame just parsed,
  or to the one still arriving.
- `nanocached-node`: a multi-key frame (`m`, `o`, `y`) that had to wait for
  `--max-in-flight-bytes` held its parsed key list, 32 bytes per key (about
  11 MB for a 1 MiB frame of one-byte keys), uncharged for as long as it
  waited, because the per-key charge was taken after the frame was parsed.
  With 300 connections each sending one such frame the node reached 2.5 GB
  against the 256 MiB budget. The connection now charges the frame as soon
  as it is fully buffered, before the key list is built, and a frame over the
  request-size limit is still refused without waiting. The charge was also
  below the measured 185 (`m`, `y`) to 194 (`o`) bytes per key of resident
  memory at a frame's peak: it is now 256 bytes per key, and 288 for `o`,
  which builds a second list for the values.
- `nanocached-proxy`: a request frame of exactly 1 MiB, or up to ten bytes
  under it, passed the proxy but was refused by the node once the proxy
  added its own tag to the header; the proxy could not match the node's
  `En` reply, dropped the shared backend connection and failed the other
  clients' requests in flight on it. The proxy now refuses a client frame
  that would be over the node's limit after the tag is added (SDKs stop at
  1 MiB minus 256 bytes and are not affected).
- `nanocached-node`: a migration mark made from a re-replicated `U` frame
  kept the whole received frame, value included, in memory until the sweep
  or an abandon, while the memory bound counted only the key name. The mark
  now holds a copy of the name.
- `nanocached-node`: a migration mark (the record that a staged join took a
  key away, kept until the sweep removes the copy) was charged the length of
  the namespace's name as well as the key's, once per marked key, although a
  mark copies only the key. A join that handed off many small keys under a
  long-named namespace inflated the memory accounting by the name's length
  per key (64 MiB for a thousand keys under a 64 KiB name) and the next write
  evicted other namespaces' live entries to make room for it. A mark is now
  charged its key copy plus a fixed overhead, whatever the namespace's name.
- `nanocached-node`: an `M` that supersedes a completed handoff, or an `X`
  that abandons one, restored the handoff's marked copies one cache round
  trip per key before writing its ack, about 12 µs a key: a node holding a
  million marked copies answered 12 s late, past the 10 s discovery waits for
  the ack, so discovery retried the `M` into a conflict and abandoned the
  join again. The restore is now one cache command for the whole list.
- `nanocached-node`: a copy that a join took away while this node was still
  sending to the joiner (a re-replicated put-if-absent for a key the join
  moved) was marked dead but missing from the handoff's list of marks, so
  an abandoned join left it marked although this node owns the key again:
  skipped by re-replication, and removed by a sweep when another owner
  exists. The list now keeps those marks, on completion and when the
  transfer is cancelled or fails.
- `nanocached-node`: restoring a handoff's dead copies after a `G` verdict
  from discovery, or after a migration was cancelled or failed part-way,
  still sent the cache one command per marked key, about 12.5 us each (3.7 s
  for 300,000 keys; 12 s per million). The `G` restore runs inline in the
  heartbeat loop, so a node with enough marked keys (about 800,000 at the
  default liveness timeout, 80,000 at the minimum) stopped heartbeating
  until discovery evicted it; the rollback kept the migration slot occupied
  for the whole restore, so an `X` gave up waiting for it and acked anyway
  and the next `M` for the same joiner was refused as a conflict. Both
  restores are now one cache command for the whole list, as the `M` and `X`
  restores already were.
- `nanocached-discovery`: a joiner whose host died without closing its
  connection (power loss, hypervisor failure, a partition) stayed registered,
  because nothing set TCP keepalive on the connection that is a joiner's
  liveness. If it was the oldest waiting joiner its join started, every
  node's migration to the dead address failed without a report, and the join
  held the queue until the migration timeout (60 s and up to 2 h). Discovery
  now enables TCP keepalive on the connections it accepts (first probe after
  10 s idle, then every 5 s, 3 probes on Linux), so such a joiner is dropped
  after about 25 s.
- `nanocached-node`: the per-key working memory of a multi-key frame (`m`,
  `o`, `y`) was not counted against `--max-in-flight-bytes`. The node builds
  several lists with an entry per key, about 100 bytes each, and a 1 MiB
  frame of one-byte keys holds about 350,000 keys, so tens of megabytes
  while it runs; the budget charged only the receive buffer (about 1 MiB)
  and the reply's values, so the default 256 MiB admitted hundreds of such
  frames at once. In a test, 50 simultaneous 1 MiB `m` frames took the node
  to 2 GiB and 200 to about 6.7 GiB, enough to kill a 1 GiB task from a
  single client address. A multi-key frame is now charged 128 bytes per key
  before the lists are built, until its reply is written. A frame that costs
  more than the whole budget waits for it to be free and then runs alone;
  one that cannot get its charge within 10 seconds closes its connection,
  like a reply that cannot be charged.
- `nanocached-node`, `nanocached-proxy`, `nanocached-discovery`: a
  `NANOCACHED_AUTH_SECRET` (or, for the proxy, the deprecated
  `NANOCACHED_SECRET`) that was set but not valid UTF-8 counted as unset, so
  the server started without authentication, on a loopback bind without a
  warning. Such a value is now refused at startup with a message naming the
  variable: every SDK sends the secret as UTF-8, so no client could have
  presented it.

## [0.5.1] - 2026-10-27

### Fixed

- `nanocached-node`: a key expired by a touch (`t`/`y` with a TTL of
  `0`) while a join's handoff was in flight came back on the joiner. The
  expiry reached the joiner as an unconditional handoff on the forwarding
  connection and was stored as an entry that had just expired. A copy of
  the key that a re-replication pass had delivered put-if-absent to
  another old owner moments earlier — one whose own handoff to the joiner
  was in flight — was relayed to the joiner from that node's forward
  queue, as it arrived, and the queue drained behind other forwards: the
  relay landed after the expiry, the expired entry counted as absent to
  it, and the key was live again on the joiner, with no TTL; the joiner's
  next re-replication (after the following membership change) handed it
  on to the other owner, which had expired it too. A forwarded delete
  already left a tombstone on the joiner for this ordering; a handoff
  with a TTL of `0` now does the same — removal and tombstone — so the
  late put-if-absent copy is refused. Seen in `tests/e2e/chaos.sh`'s
  touch workload (2 keys in 1 of 6 runs; the order traced per key in a
  passing run, where a second forwarded expiry happened to land after
  the relay; issue #977).

- `nanocached-node`: a copy that a re-replication pass delivered to a node
  while that node's own join handoff was in flight — or had just taken its
  key snapshot — was stored without the dead-copy mark the handoff gives
  every key it moves to the joiner, although the handoff's ring already
  gave the key to the joiner and not to this node. The node then held a
  live copy of a key it did not own, which no write reached (clients route
  by the published ring, no forwarding window covered it), and its next
  join handoff passed that copy on: a key the owners had deleted or
  expired meanwhile came back on the new joiner, as its primary, and the
  SDK read it as present. Such a copy is now marked on arrival while the
  join is still unconfirmed, like the keys the snapshot sent (it is still
  relayed to the joiner), so the mark sweep removes it and the next
  handoff never sees it; once discovery has confirmed the join a copy
  arriving for a key the joiner owns is left live, since it may as well be
  a promotion under a membership newer than the join's. The
  re-replication pass a node runs when a join flips its ring had the
  same effect from the other side: while the join was unconfirmed it
  handed the dead copies the handoff had just marked to the joiner again,
  put-if-absent, and one landing after a client had expired or deleted
  the key on the joiner brought it back. A dead copy now never goes to
  the joiner whose handoff took it (the slot's own or a lingering one);
  another owner a ring change promoted still gets it while the marks are
  held. And an expiry that reached a decommissioning node as a forwarded
  handoff (a touch with a TTL of `0`, relayed through a window) was not
  passed on to the node's entrant, because a handoff that leaves the value
  as it was did not count as a change — the gate that stops a drained
  value from circling back; the entrant kept the key alive and handed it to
  the next joiner. A handoff that gives a key a TTL it did not have, removes
  the one it had, or expires it now counts as a change; one that only
  shortens a TTL still does not, since that is what an echo of the node's
  own drain looks like.

- `nanocached-node`: a write landing on a node during the forwarding
  window of a re-replication pass (the 60 s after a membership change in
  which such writes are mirrored to the owners the change promoted) was
  forwarded by the ring snapshot the pass was computed with. A join adopted
  inside that window can take a key away from an owner the snapshot
  promoted; the write still went there, as an unconditional handoff, landed
  on the dead copy the join had left and revived it as a live copy no one
  forwards to again. When a later eviction made that node an owner of the
  key once more, the revived copy — stale by every write since — was
  present, so the put-if-absent re-replication from the surviving owner was
  refused and the node served and handed on the stale copy. A touch that
  shortened the TTL in the window, followed by one that removed it on the
  owners, left the copy to expire: a replica missing, and a miss from the
  primary once a fresh joiner had been handed the copy. A write during the
  window is now mirrored to a promoted owner only while that owner still
  owns the key under the newest membership the node has adopted.

- `nanocached-node`: a key deleted (`D`/`d`) or expired by a touch
  (`t`/`y` with a TTL of `0`) while a former owner still held the dead copy
  a join had taken from it came back — with the old value and no TTL
  — when a leave made that node an owner of the key again before the
  mark sweep had removed the copy (a decommission within a few seconds of
  the join; a liveness eviction takes longer than the sweep). The sweep
  kept and unmarked every dead copy of a key the node owned again, on the
  assumption that only a joiner's eviction could hand a key back, and a
  delete leaves nothing for the re-replication after the change to carry
  over it (a rewritten key was repaired that way). The sweep now keeps a
  dead copy only when no other current owner was an owner under the
  previously published ring, that is when nobody else can re-replicate a
  fresher state (replication factor 1 with the joiner gone, or every other
  holder gone); otherwise the copy goes, and the put-if-absent
  re-replication after the change — which now overwrites a copy that
  is still marked instead of refusing it as present — brings the key
  back only if an owner still has it. The sweep also runs as soon as a
  membership is published rather than up to 5 s later. The same dead
  copies were also handed on by the node that held them: a decommission
  drain, a re-replication after a membership change and a join transfer
  all read every key the node holds, dead copies included, so a displaced
  node whose re-replication pass (after an eviction) outran the sweep sent
  its dead, pre-expiry copies put-if-absent to a joiner that had just
  expired the keys. A handoff sender now leaves out a copy whose mark has
  been released (a join transfer always; a drain or a re-replication while
  no join it sent is still undecided). Reproduced with
  `tests/e2e/chaos.sh`'s touch workload (3–8 keys per 6-round run) and a
  deterministic join → delete/expire → decommission script: 99–106 of
  600 keys per class before, 0 after (issue #970).

## [0.5.0] - 2026-10-26

### Added

- `nanocached-node`: the `y` command touches a batch of keys of one namespace
  in one frame, `y <ns-len> <n> <key-len>... [ttl] [G]`: one TTL for the whole
  batch, with `t`'s rules (the TTL counts from receipt, `0` expires every key
  at once, omitting it removes the TTL, a missing key is a miss and is never
  created). Without `G` the reply is `Y <n> <result>...` with `S`, `N` or `W`
  per key; with `G` it is `m`'s `M` reply for the keys it touched, and a value
  that does not fit the 16 MiB reply limit is answered `-` and left
  untouched. Like `t` it is idempotent and not primary-only, and each touched
  key is forwarded during a join or a decommission as the value with its new
  TTL, like a set. A node older than this release answers `En` and closes the
  connection.
- `nanocached-node`: `nanocached_node_touches_total` counts the touches a
  node handles, each `t` frame and each key of a `y` frame, plain and `G`,
  found or not, and `nanocached_node_touch_misses_total` counts the ones that
  found no live entry (a plain touch of a missing key shows up only there; a `t ... G`
  miss is also in `misses_total`, as for `g`). A touch forwarded to a joiner
  or an entrant travels as a handoff set and is not counted, like
  `sets_total`. The CloudWatch allow-list selector in the metrics guide
  matches both.
- `nanocached-node`: the `t` command refreshes or removes an entry's TTL in
  place, without rewriting its value, and with `G` also returns the value
  (`V <len> [<ttl>]`) and counts as a read. `t <ns-len> <key-len> [ttl] [G]`:
  the TTL counts from receipt, `0` expires the entry at once, and omitting
  it removes the TTL; a missing or expired key answers `N` and is never
  created. Unlike `i`/`k`/`x` it is not primary-only: it is idempotent, so
  every owner of the key accepts it. During a join or a decommission it is
  forwarded to the joiner or the entrant as the value with its new TTL, like
  a set. A node older than this release answers `En` and closes the
  connection, so upgrade every node before a client sends it. No SDK,
  adapter or the proxy uses it yet.
- `nanocached-proxy` routes the `y` command: a batch is split into one
  sub-frame per owner address and the answers are put back in the client's
  order, like `m` and `o`. Every owner of a key is sent it, as `t` is; a
  batch with `G` sends each key's primary a `y ... G` for the keys it is
  primary of (its answer is the client's) and every other owner the plain
  form. A key whose primary answers `W`, or whose sub-frame fails, is sent
  again once over a refreshed ring (a touch is idempotent), and a key still
  wrong after that is answered `W` on its own, not the whole frame. The proxy
  needs a node that knows `y`.
- `nanocached-proxy` routes the `t` command: it goes to every owner of the key
  like a set, the answer comes from the primary, and a get-and-touch (`G`)
  asks only the primary for the value (replicas get the plain touch). A stale
  ring is refreshed and the touch sent again. A touch is idempotent, so unlike
  `i`/`k`/`x` it is re-sent after a connection that failed once, and a
  retry-capable client is answered `R` when the node cannot be reached, not
  the fatal `E`. The proxy needs a node that knows `t`.
- `nanocached-node`, `nanocached-discovery` and `nanocached-proxy` print a
  one-line `WARN` at startup when they listen on an address that is not
  loopback and `NANOCACHED_AUTH_SECRET` is unset or empty: anyone who can
  reach the port can then read and write every entry. The check uses the
  address the listener actually bound, so `--host localhost` stays silent
  and a specific private address warns like `0.0.0.0`. Startup is not
  refused (a container has to listen on `0.0.0.0`); set a secret, bind
  loopback, or restrict the port at the network layer.

### Fixed

- `nanocached-proxy`: a `ttl=0` touch (`t`, `y`, plain or `G`) sends the
  plain legs to a key's other owners only once the primary has answered. They
  used to go out together with the primary leg, so while the primary leg was
  failing (unreachable, or `W` from a stale ring) a replica had already
  expired its copy; the re-fan over the refreshed ring then asked that
  replica, now the primary, for a key it no longer held, answered `N` for a
  key that existed, and a `G` lost the value for good. Those deferred legs
  run after the primary's answer, outside the pipelined-order guarantee the
  initial dispatch gives, like the retry paths. A positive or removed TTL
  keeps the concurrent fan-out.
- `nanocached-proxy`: a `ttl=0` touch (`t`, `y`, plain or `G`) whose reply is
  lost after the frame may have reached the node is no longer sent again. A
  `ttl=0` touch expires the keys it finds, so the second frame answered them
  as misses and a `G` lost the value the first one consumed. The client now
  gets the fatal `E`, as for `i`, `k` and `x`, and reads the key to learn what
  happened; a frame that provably never left the proxy is still retried.
- `nanocached-proxy`: the deferred plain legs of a `ttl=0` `y` batch go to
  every current owner of a key but the node that answered for it, as the
  single-key `t` path and the SDKs send them, and they go out before the
  frame is answered, whatever that answer is. They used to go to the ring's
  rank 1 and below, which, once the retry pass had refreshed the ring, could
  skip a key's new first owner and touch the node that had already expired
  its copy again; and a frame whose outcome was unknown (`E`) skipped them
  for every key, leaving the replicas of the keys that had been answered
  holding copies the caller asked to expire.

### Security

- Updated `rustls-webpki` to 0.103.16 in the node, proxy and discovery
  binaries (RUSTSEC-2026-0382): earlier versions accept certificate paths
  through the eight eMudhra intermediate CA certificates whose private keys
  are now publicly recoverable, when the trust anchors in use allow such a
  path. The binaries trust only the CA file given with `--tls-ca` and never
  the system's roots, so a deployment whose CA file holds no emSign root was
  not exposed; the update closes the path for one that does.

## [0.4.8] - 2026-10-21

### Fixed

- `nanocached-node` forwards a clear it receives while re-replicating
  after an eviction to every other member of the new ring, behind the
  writes it has already mirrored to the owners the change promoted. The
  clear used to go through a join's and a decommission's window only,
  so a write this node had acknowledged and mirrored to a promoted
  owner could land there after the client's own clear and leave the
  cleared key on that one owner.
- `nanocached-node` asks discovery for the list clients route by (`L`)
  when it refreshes the published roster before refusing a key, no
  longer for the node roster (`T`), which lists every registered node,
  a waiting or joining one included: under a ring with such a node in
  it the node owned fewer keys than under the published list, so the
  refresh refused, for the rest of a heartbeat, the keys it exists to
  serve. A refresh also no longer replaces a roster the heartbeat loop
  noted while the ask was in flight, which is the newer view.
- `nanocached-node` no longer hangs a client connection on a forward
  queue that has no drainer. A write forwarded to a joiner or an
  entrant waits for room when that target's queue is full, until the
  queue's drainer makes some; a queue whose drainer could not be
  started (the drainer channel full with its waiters at their cap) or
  died kept its writes and had no drainer, so the next forward to that
  target that did not fit waited forever, and with it the client
  request behind it. Such a queue now admits the write and the forward
  starts the drainer.
- `nanocached-node` no longer sends a clear or a handed-off write around
  in circles between two nodes. A clear forwarded to another node was
  byte-identical to a client's, so a node decommissioning while its
  join source still forwarded to it mirrored the clear back, the source
  forwarded it on again, and every write either took in between was
  wiped until a window closed; and a handoff (`U`/`u`) applied here was
  relayed to every join target, including a confirmed one its sender
  had already reached, so a leaver's drained value came back to it
  through its entrant and overwrote the newer value it held. Forwarded
  clears now travel as their own frame (`f`, carrying the receiver's
  membership token) and go on to a decommission's entrants only when
  they removed something here, and a node relays a handoff write or
  delete only to a joiner discovery has not confirmed yet (a client
  write relayed to that joiner by a node two joins back is now not
  relayed on; it reaches the joiner on the next write). During a
  rolling upgrade, a node still on an earlier version answers `f` with
  an error, so a clear forwarded to it while the versions are mixed is
  not applied there.
- `nanocached-node` forwards a clear it receives while decommissioning to
  every surviving node, behind the writes it has already queued for
  them. The clear used to go only to a join's targets, so a write this
  node had acknowledged and queued for its entrant could land there
  after the client's own clear and leave the cleared key on that one
  owner (#688).
- `nanocached-node` keeps a key deleted when a relayed handoff delete
  (`u`) and a put-if-absent handoff of the same key (`U … A`) cross: the
  delete leaves a two-minute tombstone the put-if-absent is refused
  against. A join transfer and a re-replication read each key as they
  go and send it on their own connection, so a copy read before a
  client's delete could land after the relayed delete and bring the key
  back on the joiner — seen with two joins a few seconds apart, where
  several old owners send the same key (#690).
- `nanocached-node` mirrors the client writes it accepts during a
  re-replication, and for 60 s after it, to the owner the eviction
  promoted — as unconditional `U`/`u` handoffs, the way a decommission
  already mirrors them to its entrant. A client keeps its node list for
  up to 30 s after an eviction (every SDK), so its writes reached the
  surviving old owners only, and the promoted owner kept the copy the
  pass had handed it: an acknowledged write, delete or increment was
  missing on that one owner until the key was written again (#689).
- `nanocached-node`'s sweep no longer reclaims a marked copy of a key
  the node owns again. A join marks the keys it moves as dead copies for
  the sweep; when that joiner is evicted the keys come back to the node,
  but the marks stayed, so a put-if-absent re-replication arriving while
  a later join's transfer held the sweep paused was refused as
  "present", and the sweep then deleted the copy it had refused the
  write for. A marked copy of a key the adopted ring gives this node is
  now unmarked and kept (#682).

### Changed

- `nanocached-node` and `nanocached-proxy` reject a `--max-connections`
  or `--max-in-flight-bytes` above what the budget can count
  (`tokio`'s semaphore limit) at argument parsing, instead of panicking
  after "listening" was printed.
- `nanocached-node`'s smallest accepted `--namespace-budget` is ten
  entry overheads and so rises from 1,000 to 1,800 bytes with the
  overhead change below; a budget in that range is now refused at
  startup.
- `nanocached-node` charges each entry 180 bytes and each non-default
  namespace 750 bytes of overhead against `--max-memory` (was 100 and
  256), the figures measured on the container image. A node filled with
  tiny entries used 1.6× its budget in resident memory, one filled with
  tiny namespaces 2.3×, so the documented sizing (a 512 MiB cache in a
  1 GiB task) did not hold for them. Capacity in entries at a given
  `--max-memory` drops accordingly: about 1.4M small entries at the
  default 256 MiB instead of 2–3M (#697).
- `nanocached-proxy` answers the fatal `E` (and closes) instead of the
  retryable `R` when its connection to a node fails after an `i`, `k` or
  `x` may have reached the node. `R` is defined as "not applied, re-send",
  and every SDK re-sent on it, so a counter could move twice and a
  compare-and-set could report failure for a condition it had applied.
  Idempotent writes and requests that provably never left the proxy keep
  getting `R` (#656).
- `nanocached-node` answers `W` to `i`, `k` and `x` on a key it owns but is
  not the primary for. Any owner used to run them, so after a join a
  client with a stale ring and one with the fresh ring could both win the
  same `put_if_absent` or CAS, or both receive the same counter value,
  for as long as the stale client kept its ring; concurrent increments in
  the seconds after a join lost updates the same way. Plain writes are
  unchanged (every owner accepts them); the SDKs and the proxy already
  refresh and retry on `W` (#718, #655).

### Added

- `nanocached-proxy` logs a replica leg of `S`/`D` (and of the result
  write after `i`/`k`/`x`) that a node answered `W` or `E`, naming the
  node, and counts every such leg in a new
  `nanocached_proxy_replica_refusals_total` metric. Before, only a leg
  that failed at the transport level or a multi-set leg left a line;
  a refused leg changed nothing the client could see and nothing the
  operator could see either (#719).

### Fixed

- A node decommissioned inside its own join's forwarding window no
  longer overwrites newer acknowledged writes on the surviving owners.
  Its drain reached an entrant, which applied each key and relayed it to
  its join targets — the leaver itself, still inside that window — and
  the leaver relayed the echo back to the entrant, so the drained value
  circled between the two until the entrant's heartbeat revoked the
  forward, overwriting on each pass whatever a client had written to the
  entrant in between: sets, deletes, counters, compare-and-sets and
  multi-sets acknowledged in those seconds came back as the older value.
  A leaving node now relays a handoff (`U`/`u`) to its entrant only when
  it changed the leaver's own store; an echo of its drain, or a delete
  of a key it does not hold, stops there (#680, #717). The conformance
  harness gains a `joinfresh` scenario (a joiner decommissioned 6 s
  after it is listed) for it.
- `nanocached-node` answers `En\n` before closing the connection on a
  request it cannot parse (an unknown command, a malformed length or TTL,
  an empty key) or one over the request-size limit. It used to close
  with no reply, while `docs/protocol.html` promised an `E` and the proxy
  sent one, so a hand-written client could not tell a rejected request
  from a dropped connection; for an over-size request the node now also
  waits briefly for the client to close first, so the reply is not lost
  to a reset (#654, #733).
- `nanocached-node` and `nanocached-discovery` deliver their `B` (busy)
  reply to a client refused at the connection limit. The reply was
  written and the socket dropped at once, with the client's own `A`
  frame still unread in it, and closing on unread bytes is a reset: the
  client read "connection reset by peer" and never the `B`, on Linux
  and macOS alike. The over-limit path now half-closes after the reply
  and reads the client's bytes away, briefly, so the close is a FIN that
  follows the `B` (#663).
- `nanocached-node` frees the entries a `c`/`F` (clear) removed on a
  thread of their own instead of on the cache thread. Dropping the map
  freed every entry inline, so a clear of 3,000,000 small entries held
  every other request on the node for 0.9 s; now the cache thread does
  one map removal and returns, and the memory is returned over the
  moments that follow (a map under 4,096 entries is still freed inline,
  in well under a millisecond). The protocol page and the six SDK and
  adapter READMEs that called this an O(1) drop with memory reclaimed
  immediately now say what happens (#702, #732).
- `nanocached-node` bounds what it queues for a node it is forwarding
  writes to (a joiner during a join, an entrant during a decommission)
  at 64 MiB per target, counting each queued write's key and value, a
  per-entry overhead and each namespace allocation once. The queue had
  no bound and a queued write pinned the whole client frame it came
  from, so a joiner that stopped answering let a few hundred tiny writes
  under a 1 MB namespace take a 256 MiB node down. A client write that
  does not fit is held, before its ack, until the queue has room; to
  make that possible every forward is now queued before the client's
  reply is written rather than after (#694).
- Text a user sees no longer carries issue numbers or references to
- `nanocached-node` asks discovery for the current member list before
  answering `W` for a key its own ring does not grant (at most once a
  second, each ask bounded at a second), and serves the key when the
  published list makes it an owner. A node's ring followed discovery
  only on its next heartbeat — up to 5 s after a leave or an eviction
  was published, and not at all while a join was pending on the node —
  so a client that already routed by the new list had its write to the
  new owner refused; the SDKs drop a refused replica leg, and the owner
  kept the older copy it had been re-replicated for the key's lifetime
  (#681; the kill-window stale owners of #689 are the same refusal). or references to
  documentation sections that do not exist: the `/metrics` HELP lines
  for `connections_max`, `incrs_total`, `cas_sets_total`,
  `cas_deletes_total` and `namespace_budget_bytes`, five discovery
  `WARN` lines, the node's `--help` text and its `--max-memory` error
  now state the reason in words (#669, #737).

## [0.4.7] - 2026-10-19

### Fixed

- `nanocached-node`: the `# HELP` line of `nanocached_node_sets_total`
  said a staged join's migration transfer and a decommissioning node's
  drain-out were counted there. Both travel as `U` handoff frames since
  the join bulk transfer moved to them (#266), and handoff writes bypass
  the client counters (#394), so the counter has counted client writes
  only; the description now says so. Found while verifying the metrics
  guide (#169): a joiner's `entries` rose to the migrated count while its
  `sets_total` stayed at 0.
- `nanocached-proxy`: warns at start-up when TLS is configured in one
  direction only (`--tls-cert`/`--tls-key` without `--tls-ca`, or the
  reverse), as the node and discovery binaries already did; a proxy with no
  `--tls-ca` against a TLS-only cluster looked fine to its clients and never
  obtained a roster, and its own log never said why. A roster-refresh
  failure that looks like a plaintext request to a TLS-only peer (the
  connection closed before the first reply) now says so and names the flag.

## [0.4.6] - 2026-10-17

### Fixed

- `nanocached-node`: the ownership reclaim pass (#582) no longer takes a
  snapshot of every key every 30 s. Each pass started with a full key walk
  on the cache task (about 25 ms per million keys, during which every
  request waits) that held 64 bytes per key outside `--max-memory` (61 MiB
  at 1M keys, 183 MiB at 3M — roughly the default limit's worth of small
  entries) and then re-checked ownership of every key on the same task
  (about 200 ms per million), in steady state with nothing to remove. The
  pass now remembers what its last complete run judged against — the
  published-membership history, how many of those memberships the grace
  window still covers, and the cache's count of handoff writes — and skips
  the snapshot while none of the three has moved, which outside a
  membership change is always. An abandon that reverts a handoff's ring
  also re-arms it, since the keys admitted under that unpublished ring are
  what the pass exists to find. `docs/architecture.html`'s "Known limits"
  now lists the reclaim pass among the walkers and the snapshot's
  transient size (#594).
- `nanocached-node`: a `G` verdict from discovery (#571, "the joiner you
  asked about has left") no longer takes the remnant an `X` for the same
  join left behind (#573). The remnant keeps the abandoned slot's
  `forward_revoked` flag so the forwards already queued against that slot
  stay revoked, and that flag is also the identity the heartbeat carried
  — so when the `X` landed before the heartbeat's ack, the `G` matched the
  remnant, "abandoned" it (nothing to restore, the remnant is rebuilt with
  its lingering windows intact) and scheduled a re-replication over a ring
  nobody left, which superseded whichever real re-replication was in
  flight and left its unsent keys for the next ring change. Needs another
  join inside the previous joiner's forwarding grace and the `X` beating
  the ack; found by review, reproduced in a unit test, not in Docker
  (#595).
- `nanocached-node`: a handoff write (`U`/`u`) for a key this node already
  owns under the membership it has adopted no longer pauses the ownership
  reclaim pass (#582) for 120 s. The pause exists for a key received ahead
  of its ring — a leaver's handoff before the post-leave roster publishes,
  a re-replication before the roster that made this node a target — which
  no ownership check the pass holds can see; it fired for every handoff
  write, so each re-replication `u` a survivor received after an eviction
  or leave, and a leaver's forwards for keys the receiver already held as
  a replica, postponed its reclaim of leftovers from an earlier join by the
  drain or the churn plus 120 s. The connection handler now tells the cache
  whether the key was owned when the write landed; only a key that was not
  pauses the pass (and counts toward the #594 mark). Delay, not loss, from
  reading the code (#601).

### Security

- Updated `rustls` to 0.23.46 in the node, proxy and discovery binaries
  (RUSTSEC-2026-0346: `Debug` impls for client session values exposed TLS
  secrets; RUSTSEC-2026-0347: buffered application data was sent to the
  outer server after an ECH rejection; RUSTSEC-2026-0348: Brotli
  certificate decompression could allocate up to 1 GiB before
  authentication; RUSTSEC-2026-0349: an unauthenticated ServerHello could
  downgrade later connections to classical key exchange). The crate's
  lower bound is raised to 0.23.46 as well (#593).

## [0.4.5] - 2026-10-15

### Fixed

- `nanocached-node`: abandoning a handoff no longer ends the forwarding
  windows of the joiners before it. Since #564 a superseded handoff keeps
  forwarding from the new slot's `lingering` list, but the three ways a slot
  is dropped — an `X` (or a `G`, #571) for its joiner, that joiner's
  eviction read from a heartbeat roster, and a transfer that aborts or
  fails — took the whole slot with it, lingering entries included, so a
  client that still wrote to the old owners stopped reaching an earlier
  joiner inside its grace and that joiner fell behind. All three now leave
  the still-open lingering forwards behind in a closed remnant of the slot
  (own window shut, confirmed, no marks) that clears once their windows
  end. The remnant is never taken for the handoff it was cut from (a
  retried `M` starts a new transfer rather than being acked as a
  duplicate), and the eviction check still revokes a departed joiner's
  queued forwards whatever the state of its window but only closes a
  window that is actually open, so the remnant is not re-evicted on every
  ack. Found by a review of
  #569–#572; not reproduced in Docker (it needs a second join to be
  abandoned, or its joiner to leave unseen or be evicted, inside the first
  joiner's grace).
- `nanocached-node` / `nanocached-discovery`: a sender no longer keeps
  forwarding to a joiner that left within one heartbeat interval of its
  promotion (#571). The heartbeat ack lists the members discovery knows, so
  a joiner that was promoted and decommissioned between two of a sender's
  heartbeats never appeared in a roster that sender saw; its handoff slot
  stayed completed but unconfirmed, which the node read as "not promoted
  yet", and it forwarded every concurrent write for those keys to the
  departed node until the forwarding grace ran out (2,515 refused forwards
  over 65 s in a Docker reproduction) and held the slot's dead-copy marks
  until the next join. No data was lost: the marks were held back from the
  sweep, the leaver's drain handoff had re-sent the keys, and the next `M`
  restored the rest. The heartbeat (`H`) now carries a trailing
  `<joiner-len>` field and the joiner's name while the node has such a
  slot; discovery answers the ack with one more line, `K` (still
  registered, or not known to be gone) or `G` (on record as having left,
  been evicted or abandoned, and not registered since), and on `G` the
  node abandons the slot as it does for an `X` — only that very slot, not
  one a same-name retry installed meanwhile — and re-replicates the keys
  the departed joiner owned from its post-join ring, since the reverted
  membership view hides that drop from the usual trigger. Discovery reports a name
  gone only from that record — never from mere absence, which is what a
  restarted replica's empty registry looks like — and forgets it when the
  name registers again. **Upgrade discovery before the nodes**: an older
  discovery rejects the extra heartbeat field, and a node in that state
  would be evicted for missing heartbeats.
- `nanocached-node`: a node answers `W` to every client key request until
  discovery has promoted it. Before, a request that reached a node still in
  its join handoff was served from whatever the migration had delivered so
  far, so a key that was live elsewhere read as a miss (`N`). No client's
  node list names such a node, but a client can hold a connection to it
  under another name: an SDK's connect dials every listed member and waits
  for all of them, so after a kill the dial to the dead member's address
  stays pending until its deadline, and when the replacement process starts
  listening on the same address within that time (a same-host restart) the
  dial completes, labelled with the evicted name. Every read on that
  connection missed until promotion — a few hundred in the half second
  before it in a Docker reproduction (kill, eviction, immediate restart),
  none afterwards. The `W` makes the client refresh its list, which no
  longer names the evicted node, and retry on a surviving owner. Concurrent
  writes a sender forwards to the joiner during the handoff now go as
  `U`/`u` frames, which the check does not apply to, as a lingering
  joiner's already did.
- `nanocached-node`: a join no longer ends the forwarding window of the join
  before it. A node holds one handoff slot, and a new `M` used to replace
  it and revoke its forwards even though the earlier joiner was confirmed
  and its forwarding grace (100+ seconds) was still open. A client whose
  node list had not caught up kept writing to the old owners, which from
  then on forwarded only to the newest joiner, so an earlier joiner that
  owned the key stopped receiving the writes and stayed behind (later a
  stale read once the other copies left). The superseded handoff now moves
  to a `lingering` list on the new slot, keeps its connection and its
  forwards, and receives a write for every key it owns under the current
  ring (and every `CLEAR`) until its grace ends. It is dropped and its
  forwards are revoked, as before, when its join was abandoned, when the
  same name joins again at a new generation, and when discovery evicts or
  removes it (issues #267 and #474: its address may belong to another node
  by then). Observed in a join-then-decommission-then-kill chaos run: the
  restarted node that had joined just before the next join was behind its
  peers on 4–285 keys right before the last kill (median 139) and is now
  behind on 0–47 (median 6.5); the end-to-end count of stale reads in that
  run did not change measurably because other causes dominate it (#563,
  #565). Issue #564.
- `nanocached-node`: a write forwarded to an earlier joiner that is still
  inside its forwarding window (the `lingering` list above) is now sent as
  an unconditional handoff frame (`U`/`u`, the frames a decommission's
  leave-forward already uses) instead of a plain `S`/`D`. That joiner is a
  confirmed member with a ring view of its own, which follows its heartbeat
  acks and can lag the ring the sender forwards by. Seen in the same chaos
  run after a kill, its eviction and a restart whose `M` landed one second
  later, before the survivors had adopted the eviction: the sender picked
  the earlier joiner as a target by the new ring, the joiner still ranked
  the evicted node above itself for those keys and answered `W`, and the
  three retries all fell inside the same second, so 408 writes were dropped
  as "permanently failed to forward" (five runs of a shorter reproduction:
  123–256 per run, none after the change). The slot's own joiner is not
  affected: it has no ring of its own until discovery promotes it and only
  gains ownership until the next `M` moves it into `lingering`. The WARN
  for a refused forward now says what the peer answered. A node receiving
  a `U`/`u` while it is itself decommissioning now mirrors that write to
  the decommission's entrant the way it already did for a plain `S`/`D`;
  before, a handoff frame landing after the drain snapshot (from a
  lingering joiner's old owner, a chained drain-out, or a re-replication)
  stayed on the departing node and left with it.
- `nanocached-node`: with an auth secret configured, a connection that has
  not authenticated yet is now held to what an unauthenticated peer can
  legitimately do. The node used to parse and buffer a whole request (up to
  1 MiB, and for an `M` a 32-byte span per roster entry) before checking
  `authenticated`, so each of up to 1024 unauthenticated connections could
  pin that much. Now only an `A` frame is accepted first: anything else is
  answered `En` and closed on its first byte without being buffered, an `A`
  frame (header plus secret) is capped at 4096 bytes while incomplete
  (matching discovery's pre-identification cap; a longer secret field no
  longer makes the node keep reading). Commands pipelined behind a complete
  `A` frame are unaffected, and a node with no secret behaves exactly as
  before. Because an `A` frame must now fit in 4096 bytes, the node refuses
  to start with a `NANOCACHED_AUTH_SECRET` longer than about 4080 bytes
  (discovery's identical cap already ruled such a secret out in a cluster).
- `nanocached-node`: a multi-key `m`/`o` frame no longer costs (keys x
  namespace length) on the node's single thread. A namespace can be about
  1 MiB, and the ownership checks (FNV over the whole namespace) and the
  cache lookups (SipHash over it) ran once per key, so one frame of 1-byte keys
  under a ~500 KB namespace hashed tens of gigabytes. The namespace's
  share of the key hash and its cache entry are now resolved once per
  frame, and the migration, decommission and re-replication loops hash
  each distinct namespace once. Placement is unchanged (the hash is
  byte-identical) and there is no new limit on namespace length.
- `nanocached-node`: a namespace's name is now charged to `--max-memory`
  (its length plus a fixed 256-byte overhead, released when the namespace
  empties or is cleared; the default namespace is not charged). Before, a
  stream of `s`/`o` writes naming fresh large namespaces with 1-byte keys
  and values was accounted about 100 bytes apiece while the process held
  every name, so the memory bound never evicted. Per-namespace
  `--namespace-budget` accounting and the `/metrics` per-namespace rows are
  unchanged; the namespace rows now sum to `used_bytes` minus these name
  charges.
- `nanocached-node`: client writes to keys being handed to a joining node (or
  to the entrants of a decommission) are no longer dropped when the target
  is slow. Each write was its own task behind a bounded channel, so while
  the target was busy (for example a replacement node receiving its
  handoff) the backlog passed about 4350 and the rest were dropped with a
  warning: under chaos load, 10,000 to 35,000 per node, leaving the joiner
  with older values than the cluster had acknowledged. Writes now wait in a
  per-target queue and a later write to a key replaces one still waiting
  for it, so the queue is bounded by the number of distinct keys, not by
  the number of writes, and nothing is dropped for want of room. A clear
  and a put-if-absent relay keep their place in the order. One drainer per
  target sends in order, so a large `o` costs one queue insert per key.
- `nanocached-node`: a `U` or `u` carrying the wrong membership token on a
  connection that negotiated tagged mode no longer panics the connection
  task. The rejection is now answered `R <tag>` (the tagged form of the
  retryable-error status) before the connection is closed; handoff peers
  connect untagged and still get the bare `R`.
- `nanocached-node`: `--drain-timeout` is now limited to 604800 seconds
  (7 days) and rejected above that at startup. Any larger value (the flag
  took an unbounded `u64`) overflowed the `Instant` the drain deadline is
  computed from, so the first SIGTERM panicked instead of shutting down.
- `nanocached-node`: forwarding a client write to a joining node (or a
  decommission entrant) no longer `Debug`-formats the whole key on every
  forward. A key can be about 1 MiB, so this was a per-write allocation
  and format on the node's single thread.
- `nanocached-node`: shutdown no longer waits out an unresponsive peer
  during an in-flight re-replication. The dial/auth and send legs are now
  interrupted by the shutdown signal (before, only the gaps between
  attempts noticed it, so a stalled leg held the exit for up to its 10 s
  bound), and `run` waits at most 5 s for the heartbeat task (which carries
  re-replication) before aborting it.
- `nanocached-node` and `nanocached-proxy`: an `m`/`o` frame whose body arrives
  a few bytes at a time no longer has its (O(keys)) header re-parsed on every
  read. This ran before authentication, so a large header followed by a
  trickled body could keep the node's single thread busy.
- `nanocached-node`: reporting a finished migration to discovery (`C`) is now
  bounded by one 10 s budget for the whole call. Before, the auth leg and the
  `C`/`A` exchange each had their own 10 s, so a slow discovery could hold the
  report for up to 20 s.
- `nanocached-node` and `nanocached-proxy`: an `M` (multi-get) reply is now
  bounded to 16 MiB of values. A request that named one key many times could
  make the node allocate a reply of (key count x value size), over a gigabyte
  from a ~1 MiB request; hits past the budget are now answered as misses. The
  proxy used to reject any backend `M` reply over 1 MiB of values as a
  protocol error, dropping the shared backend connection and failing every
  other client's in-flight requests on it; it now accepts up to the node's
  16 MiB and holds its own reassembled reply to the same figure.
- `nanocached-proxy` and `nanocached-discovery`: a panic while serving a
  metrics scrape is now logged (`WARN metrics connection task failed`)
  instead of going unobserved, like the node's metrics endpoint.
- `nanocached-proxy`: routing the keys of a large `m`/`o` frame no longer
  scores, sorts and copies the whole roster once per key (O(nodes log nodes)
  per key, hundreds of thousands of times for a ~1 MiB frame, on a tokio
  worker). Each key now keeps only its top owners in one pass, and keys are
  grouped by node without cloning an address per key. Key placement is
  unchanged.
- `nanocached-proxy`: a burst of `W` replies (a node mid-handoff answers `W`
  for every key it no longer owns) no longer drives one roster fetch and
  `Y` announce to every discovery replica per reply, back to back. Forced
  refreshes are now spaced at least 1 s apart and the nudges in between are
  coalesced into one fetch, and a fetched roster identical to the current
  one is no longer republished to the proxy's connections.
- `nanocached-proxy`: after a client was answered the fatal `E` (or a write to
  it failed or timed out), its connection now closes at once. Before, the
  reader kept waiting for up to the 60 s idle timeout, holding the socket,
  a connection permit and a per-IP slot; and a frame the client sent in that
  window was still run against the backends before its reply failed to
  send, so a `S` or `i` could be applied after the client had been told the
  connection was closed.
- `nanocached-discovery`: a connection's idle clock for its next command now
  starts when the previous command's handler finishes, not when it was
  parsed. A joining node that waited in the queue for more than 60 s was
  promoted and answered `R`, then closed as idle before its first heartbeat
  could arrive (it recovered by redialing and re-announcing, at the cost of a
  reconnect and a `WARN`); the same applied after a slow `C` or `V` handler.
- `nanocached-discovery`: the periodic sweep (liveness eviction, proxy
  reaping, the migration-timeout reaper) no longer pauses while an abandoned
  join's `X` fan-out or the next join's `M` fan-out is running. Those used
  to be awaited inline, so a batch of unresponsive nodes froze the sweep for
  up to ~40 s (`X`) or ~120 s (`M`, three attempts) per batch of 64, exactly
  when nodes were failing. They now run in the background, one at a time
  (as serialized with each other as before), and an eviction noticed while
  one is running is acted on as soon as it finishes.
- `nanocached-node`: once the cache is at `--max-memory`, each write no longer
  scans every namespace to find the one holding the oldest entry. A lazily
  kept min-heap of each namespace's oldest entry replaces the scan, so the
  cost per eviction no longer grows with the number of namespaces (with
  200,000 namespaces, an evicting write went from about 7.6 ms to about
  14 us). Which entry is evicted is unchanged.

### Security

- Updated `rustls` to 0.23.45 in the node, proxy and discovery binaries
  (RUSTSEC-2026-0285: TLS 1.3 handshake messages were accepted across
  encryption-level boundaries).
- `nanocached-proxy`: with an auth secret configured, a connection that has
  not yet authenticated is now held to the same bounds discovery applies. It
  may buffer at most 4096 bytes (only an `A` frame is acceptable before the
  secret is checked; a larger declared frame is refused from its header) and
  must authenticate within a fixed 60 s of being accepted. Before, it could
  declare an `A` of up to 1 MiB and trickle it in a byte per 59 s, holding
  1-2 MiB indefinitely per connection (about 1 GiB across the default 1024
  connections) because the 60 s idle timeout restarts on every read. A
  proxy with no secret is unchanged.
- `nanocached-node`, `nanocached-proxy` and `nanocached-discovery`: the
  per-source-IP connection cap now counts an IPv6 peer by its /64 prefix
  instead of its full address, and an IPv4-mapped IPv6 peer
  (`::ffff:a.b.c.d`) as the IPv4 address. Before, one /64 offered 2^64
  distinct sources, each with a full cap of its own, so a single host could
  hold every connection slot. IPv4 behavior is unchanged. Clients that share
  a /64 (hosts on one subnet, or pods on one node of an IPv6 Kubernetes
  cluster) now share one cap, so raise `--max-connections-per-ip` for them
  as for any other shared source.
- `nanocached-discovery`: the cap on concurrent `Waiting`/`Joining`
  registrations per source (`MAX_WAITING_PER_SOURCE_IP`) now counts an IPv6
  source by its /64 prefix, like the per-source-IP connection caps. Before,
  it compared the registered address text, so every address of one /64 held
  its own allowance and one host could fill the global waiting queue.

## [0.4.4] - 2026-09-09

No changes. Version aligned with the rest of the project (the first release
that also publishes the seven framework adapters).

## [0.4.3] - 2026-09-08

Server-only release.

### Added

- `nanocached-proxy --max-connections-per-ip <n>` (default 256, the same
  default the node has always had) caps client connections per source IP.
  Previously only the global `--max-connections` applied, so one client IP
  holding idle connections could exhaust the whole budget and make every
  other client see `B` while the cluster was healthy. Over the cap the proxy
  answers `B` and closes, like the node. The value must not exceed
  `--max-connections`; an unset cap follows a lowered `--max-connections`
  down (issue #520).

## [0.4.2] - 2026-09-07

### Fixed

- `nanocached-proxy` keeps its shared backend connections alive: after 30 s
  without writes it sends the SDKs' reserved keep-alive `G` probe, so the
  node's 60 s idle timeout no longer closes the connection underneath an idle
  proxy. Before, the first request after a quiet minute was written to a dead
  socket, and an `INCR`/`CAS` among them was answered with an error because a
  written frame cannot be retried. A connection lost with only the probe on it
  is now logged at INFO instead of WARN (issue #514).

## [0.4.1] - 2026-09-06

### Fixed

- `nanocached-proxy` no longer replays pipelined `INCR`/`CAS`/`CAD` requests
  that sat behind a failed reply on a shared backend connection. Those frames
  had already been written and may have been applied, but were classified as
  "not sent" and so retried after the redial, which could apply a counter
  increment twice. They now fail as "may have been applied" (issue #497).
- `nanocached-node` shutdown no longer waits up to 60 s (twice back to back)
  for a re-replication wait to time out: the waits now stop as soon as
  shutdown is requested, so a SIGTERM during a join migration or a superseded
  re-replication stays within the orchestrator's stop grace (issue #498).
- `nanocached-node` shutdown drain now also runs forwards still queued behind
  the last connection task. Before, a write already acknowledged to a client
  could be dropped unlogged without ever reaching the joining or leaving node
  (issue #502).

## [0.4.0] - 2026-09-05

First server release since 0.3.0: new `nanocached-proxy` binary and image,
namespaces, new commands, autoscaling support (metrics, health endpoints,
graceful scale-in), and the fixes from audit passes 3 to 11. The
cluster-internal frames changed (see the **Breaking** entries below):
upgrade every node and every discovery replica in the same rollout, and
upgrade nodes before clients start using namespaces.

### Added

- `nanocached-proxy` (issues #109, #110): a new binary and a third container
  image (`nanocached-proxy`) that terminates client connections and routes on
  their behalf. To a client it looks like one node that owns every key, so an
  unmodified SDK in single-address mode works against it. Reads go to the
  primary with replica fallback, writes and deletes fan out to all R owners
  with the primary's answer returned, a stale-view `W` is refreshed and
  retried, and `c`/`F` fan out to every member. All client traffic for a node
  shares one pipelined backend connection, so the node-side connection count
  is the proxy count rather than the client count. Flags: `--host`, `--port`,
  `--discovery`, `--tls-cert`/`--tls-key`/`--tls-ca`, `--max-connections`,
  `--max-connections-per-ip`, `--drain-timeout`, `--metrics-port`. The
  shared secret comes from `NANOCACHED_AUTH_SECRET` (`NANOCACHED_SECRET` is
  accepted as a deprecated fallback with a startup warning; the new name wins
  when both are set).
- Discovery serves the proxy roster (issue #122): `Y` (proxy announce), `Z`
  (proxy deregister) and `Q` (proxy list, answered `B` during the startup
  grace). Proxy entries live apart from node membership and expire after
  `--liveness-timeout` without a re-announce.
- Namespaces (issue #105): lowercase `g`/`s`/`d` commands carry a
  length-prefixed namespace ahead of the key; the uppercase `G`/`S`/`D`
  address the default namespace unchanged. Routing hashes
  `fnv1a(be32(len(ns)) || ns || key)` for a non-empty namespace and the
  legacy `fnv1a(key)` for the default one, so existing key placement does not
  move. The cache keeps one LRU sub-map per namespace. A pre-namespace node
  answers `E` and closes on a namespaced frame.
- `c <namespace-length>` clears one namespace and `F` flushes every namespace,
  both answered `C` (issue #106). On a node this is an O(1) sub-map drop.
  During a join handoff, clears are queued and replayed on the transfer stream
  so they cannot be overtaken by stale keys.
- `i` atomic counter (issue #129): answered `I <value-length> [<ttl>]`, `N`
  for a missing key, or the new `T` status when the stored value is not a
  plain decimal `i64` or the delta would overflow. In a cluster only the
  primary evaluates it and its literal result is forwarded to replicas as an
  ordinary set.
- `k`/`x` compare-and-set and compare-and-delete (issue #141): the condition
  is `A` (absent), `P` (present) or a 32-hex-digit digest, the first 16 bytes
  of the SHA-256 of the stored bytes. Primary-only evaluation with
  result-forwarding replication, like `i`. LRU eviction can reclaim a
  CAS-protected key, so this is not a distributed lock.
- `m`/`M` batched get and `o`/`O` batched set (issue #150), with one shared
  TTL per `o` batch. The proxy groups keys by owner and does one bounded
  refresh-and-retry pass for stale views, with per-key `W` for keys that still
  fail.
- Retryable-error status `R` (issue #125): `A` accepts an optional trailing
  `R` capability token (`A <len> [T] [R]`). On a connection that declared it,
  `nanocached-proxy` answers a transient upstream failure with `R` and keeps
  the connection open instead of `E` and close; legacy connections still get
  `E`. Node and discovery accept the token.
- Operations endpoints (issue #124): `--metrics-port <port>` on node, proxy
  and discovery serves `/metrics` (Prometheus text format), `/healthz` and
  `/readyz` on a separate listener, off by default and unauthenticated, so
  keep it internal. Node `/readyz` is 503 until a clustered node has adopted a
  membership view; proxy `/readyz` is 503 without a roster and while
  draining; discovery `/readyz` is 503 during the startup grace. The listeners
  accept at most 16 concurrent connections.
- Graceful scale-in (issue #124). The node, on SIGTERM, stops heartbeating,
  hands every key it owns to the node the ring promotes for it (new `U`
  handoff-store command), leaves membership with the new `V` discovery
  command, keeps forwarding writes for a short window, then exits. A second
  signal overrides the drain. The proxy, on SIGTERM, deregisters via `Z`,
  stops accepting, finishes in-flight requests and exits. `--drain-timeout
  <secs>` (default 25) bounds both and must fit the orchestrator's stop grace.
- Node flags `--max-connections <n>` (default 1024) and
  `--max-connections-per-ip <n>` (default 256) replace the compile-time
  limits (issue #126). Both must be at least 1, an explicit per-IP cap may not
  exceed the total, and an unset per-IP cap follows a lowered total down.
  The new gauge `nanocached_node_connections_max` reports the bound.
- Node flag `--namespace-budget <ns>=<bytes>` (repeatable; an empty name is
  the default namespace) caps one namespace's share of memory (issue #127):
  over its cap, a namespace evicts its own oldest entries. It is a cap, not
  a reservation, and `--max-memory` stays authoritative. Values below 1000
  bytes and duplicate namespaces are rejected (issue #355). Reported by the
  gauge `nanocached_node_namespace_budget_bytes`.
- A surviving node re-replicates keys after an eviction promotes a new owner
  (idempotent put-if-absent via `U ... A`), so a cluster no longer runs
  under-replicated until a second failure loses data (issues #266, #267).
- Discovery `T` command (node roster including membership tokens), usable only
  by a registered, `Joined` node that identifies itself with its own token.
  Decommission and eviction-triggered re-replication use it instead of `L`.

### Changed

- **Breaking: `U`/`u` handoff frames now carry the receiving node's
  membership token, and `M` carries the joining node's token** (issue #295).
  Before, any holder of the shared secret could forge a handoff frame and
  write or delete a key regardless of ownership. Frames without the token are
  rejected, so a node and a discovery server from different versions cannot
  complete a staged join or a handoff. Upgrade all nodes and all discovery
  replicas together.
- **Breaking: a clustered node now hands off its entries and leaves
  membership on SIGTERM**, within `--drain-timeout` (default 25 s). Before,
  it exited immediately. Make sure the orchestrator's stop grace (ECS
  `stopTimeout`, Kubernetes `terminationGracePeriodSeconds`) exceeds the
  budget, or pass `--drain-timeout 0` for the old behavior.
- `M` and `C` carry a join generation as an optional trailing field, so
  discovery rejects a handoff-complete report from a superseded join of the
  same node name (issue #421). A legacy peer's frames still parse, but the
  protection is complete only once every node and discovery replica has
  upgraded.
- Sets applied by handoff (`U`) no longer count toward the client-visible
  `sets_total` and `cas_sets_total` metrics; scale events do not inflate them
  (issue #394). Staged-join transfers still arrive as ordinary `S` frames and
  are counted (the metric's help text says so).

### Fixed

- Discovery serves every node parked during the startup grace once it ends,
  not just the first (issue #113).
- A node reverts its ring view when a completed join is later abandoned,
  including implicit abandonment by the next `M` (issues #93, #218), so it no
  longer answers `W` for keys of a joiner that never took them over.
- Writes during a handoff or decommission are no longer lost or reordered:
  batched `o` writes are forwarded to the joining or leaving node (issue #176;
  a later fix covers a join starting while the write was in progress), a write dropped when the forward channel was full is queued instead
  (bounded at 4096 waiters), forwards to one key are applied in order, and
  forwards queued behind a permanently failed target make one attempt until it
  answers.
- Forwards are dropped once their handoff is revoked (eviction of the joiner,
  abandoned join, superseded `M`), so a backlog no longer lands on a process
  that was handed the dead node's recycled IP (issue #474). The forwarding
  window also closes as soon as discovery evicts the joiner.
- Node: `M` retries for a crash-restarted joiner under the same name are told
  apart by join generation instead of being answered as duplicates, which had
  stalled the join until its timeout.
- Decommission now authenticates to discovery with discovery's own ack (`Od`);
  with `NANOCACHED_AUTH_SECRET` set, scale-in handoffs used to be abandoned
  and the leaver's entries lost (found in the ECS verification).
- Decommission, re-replication and abandon waits stop at shutdown, and a
  second SIGTERM during a drain exits promptly and still sends `V`.
  The migration wait is capped at min(drain budget / 4, 5 s), and transfer
  retries back off 100 ms times the attempt number.
- Re-replication after consecutive evictions no longer stalls: every
  surviving old owner may send, not only the top-ranked survivor (issue #405).
  A re-replication put-if-absent that arrives mid-handoff is relayed to the
  joining owner (issue #266).
- Node heartbeat-ack read is bounded, so a hostile discovery cannot exhaust
  memory (issue #92). `fetch_roster` and discovery line reads are bounded by
  one overall deadline rather than per byte (issues #216, #217).
- Discovery: handoff-complete reports from a superseded join generation are
  rejected (issue #421), and generations are seeded from the clock so a
  restarted discovery cannot reissue old ones.
- Discovery: an explicit `V` from a joining or waiting node now abandons the
  in-flight join and wakes a parked promotion wait, instead of stalling later
  joins and leaking a connection slot until the migration timeout (issues #297,
  #323).
- Discovery performance and bounds: the `L`, `H` and `T` responses are cached
  per roster change (issues #95, #298, #356), the registry fan-out is bounded
  (issue #299), the roster is no longer deep-cloned per ready node (issue
  #409), and duplicate `J` reconnects are not rejected by the request size
  check (issue #421).
- Proxy correctness: `INCR`, `CAS` and `CAD` are replayed only when the
  request provably never reached the wire (issues #272, #293, #322).
  Multi-get retry falls back to replicas, not only the fresh primary (issue
  #221). The proxy no longer exits on a transient accept error (issue #271),
  prunes backends for addresses that left the roster (issue #220, which
  otherwise grew without bound under autoscaling), and sets `TCP_NODELAY` on
  client and backend connections (about 40 ms stalls on pipelined bursts over
  a real network).
- Proxy DoS bounds: backend and client writes, the client TLS handshake and
  the busy reply have timeouts, so a client that stops reading can no longer
  hold a connection slot forever; discovery replicas are queried concurrently.
- Node and proxy: the header-terminating newline scan is cached per
  connection, so a header trickled in byte by byte no longer costs O(n^2)
  CPU, reachable before authentication.
- Accept loops on the node, discovery and proxy metrics listeners back off on
  fd exhaustion (issue #184), and all three bound concurrent metrics
  connections (issues #327, #358).
- Constant-time comparison for CAS digests (issue #336) and proxy tokens
  (issue #183).
- `HashRing` deduplicates repeated node names, so `owners` and `is_owner` can
  no longer disagree during a migration (issue #328).
- A new namespace's map key is copied, so it can no longer pin a whole
  pipelined receive buffer without being charged to memory (issue #406).
- Migration marks are accounted to the owning namespace, so the per-namespace
  `/metrics` rows sum to the global figure and `--namespace-budget` accounts
  them (found in the seventh-pass audit).

## [0.3.0] - 2026-08-22

Aligned release of the server and all six SDKs. It fixes the cluster
data-loss and availability bugs found in the 0.2.0 end-to-end run (issues
#61 to #63, #66).

### Changed

- **Breaking: the discovery heartbeat acknowledgment now carries the current
  member roster** (`A <count> <r>` followed by `L`-shaped entries; a bare `A`
  during the startup grace or a replication-factor dispute) instead of a bare
  `A`. Nodes adopt their primary replica's roster whenever it differs from
  their current view. **Upgrade nodes before discovery servers:** a new node
  accepts either form, an old node redials on every heartbeat when handed the
  new one (issue #61).
- Failed auth handshakes with discovery log their cause, and a peer closing
  without TLS `close_notify` logs at INFO instead of one WARN per
  disconnect (issue #68).

### Fixed

- After an eviction, surviving nodes kept routing the dead node's keys to it:
  `W` for every such key at R=1, and writes one copy short at R>1. Each
  node now refreshes its ring view from the heartbeat ack (issue #61).
- Back-to-back or concurrent joins no longer lose keys. A source that
  finished its handoff accepts the next `M` while forwarding (the `M`'s
  `joined` roster says whether the previous join completed or was abandoned),
  and dead copies are kept until discovery confirms the join (issue #62).
- Discovery holds joins until its startup grace has ended; a `J` accepted
  during the grace parks in `Waiting` and starts once, so a restarted
  discovery no longer hands off from only the members that had re-announced
  (issue #63).
- Reads during a join: a displaced key is served locally only while the
  handoff is still forwarding and unconfirmed; once discovery confirms the
  join the old owner answers `W`, so a stale client lands on the joiner
  instead of missing (issue #66).

## [0.2.0] - 2026-08-22

First aligned release of the server and all six SDKs at one version. 0.1.x
were pipeline-validation releases; as a pre-1.0 line, breaking changes ship
without a deprecation cycle and are listed here.

### Added

- Baseline feature set: `G`/`S`/`D` with optional TTL, shared-secret
  authentication (`A`), optional TLS on every connection, pipelining, echoed
  response tags (tagged mode) so a pipeline cannot desynchronize, idle
  timeouts, and request-size and connection limits (256 connections per
  source IP).
- Memory-bounded cache with LRU eviction, `--max-memory <bytes>` (default
  256 MiB, minimum 1 MiB).
- Cluster mode through `nanocached-discovery`: nodes register with
  `--discovery`, keys are placed by rendezvous hashing and replicated to the
  top R nodes (`--replication-factor`, default 2), joins migrate keys in a
  staged handoff, and discovery runs as soft-state replicas (HA). Membership
  commands between nodes and discovery are authenticated with a per-node
  token.
- Container images for `nanocached-node` and `nanocached-discovery`
  (separate Dockerfile targets).

[Unreleased]: https://github.com/nanocached/nanocached/compare/server/v0.8.0...HEAD
[0.8.0]: https://github.com/nanocached/nanocached/compare/server/v0.7.0...server/v0.8.0
[0.7.0]: https://github.com/nanocached/nanocached/compare/server/v0.6.2...server/v0.7.0
[0.6.2]: https://github.com/nanocached/nanocached/compare/server/v0.6.1...server/v0.6.2
[0.6.1]: https://github.com/nanocached/nanocached/compare/server/v0.6.0...server/v0.6.1
[0.6.0]: https://github.com/nanocached/nanocached/compare/server/v0.5.1...server/v0.6.0
[0.5.1]: https://github.com/nanocached/nanocached/compare/server/v0.5.0...server/v0.5.1
[0.5.0]: https://github.com/nanocached/nanocached/compare/server/v0.4.8...server/v0.5.0
[0.4.8]: https://github.com/nanocached/nanocached/compare/server/v0.4.7...server/v0.4.8
[0.4.7]: https://github.com/nanocached/nanocached/compare/server/v0.4.6...server/v0.4.7
[0.4.6]: https://github.com/nanocached/nanocached/compare/server/v0.4.5...server/v0.4.6
[0.4.5]: https://github.com/nanocached/nanocached/compare/server/v0.4.4...server/v0.4.5
[0.4.4]: https://github.com/nanocached/nanocached/compare/server/v0.4.3...server/v0.4.4
[0.4.3]: https://github.com/nanocached/nanocached/compare/server/v0.4.2...server/v0.4.3
[0.4.2]: https://github.com/nanocached/nanocached/compare/server/v0.4.1...server/v0.4.2
[0.4.1]: https://github.com/nanocached/nanocached/compare/server/v0.4.0...server/v0.4.1
[0.4.0]: https://github.com/nanocached/nanocached/compare/server/v0.3.0...server/v0.4.0
[0.3.0]: https://github.com/nanocached/nanocached/compare/server/v0.2.0...server/v0.3.0
[0.2.0]: https://github.com/nanocached/nanocached/releases/tag/server/v0.2.0
