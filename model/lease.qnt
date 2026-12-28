// The lease rules for one shard: at most one node serves it at any time.
//
// Left out: replicas and data (the Rust simulation covers them), and clocks that run at different
// speeds. WAIT must be longer than LEASE by the most that two clocks can drift apart in that time.
module lease {
  // How long a node may serve after it asked, and how long the leader waits after a grant.
  const LEASE: int
  const WAIT: int
  // Whether the leader of a planned move checks that the old primary knew about it.
  const CHECK: bool

  // While a shard is moving, its primary does not serve it.
  type ShardMap = { version: int, primary: int, moving: bool }
  // `version` is the newest map the node knew.
  type Renewal = { node: int, sent: int, version: int }
  // A leader of the control group. An old one may not know yet that it was replaced.
  type Leader = { granted: int -> int, map: ShardMap, proposed: bool }

  pure val NODES = 0.to(2)

  var now: int
  // The newest term. Its leader is the only one that can commit.
  var term: int
  var leaders: int -> Leader
  var committed: ShardMap
  // Requests on the way to a leader.
  var asked: Set[Renewal]
  // Requests for which the leader of that term has asked a majority whether it still leads.
  var checked: Set[{ term: int, renewal: Renewal }]
  // Grants on the way to a node.
  var granted: Set[{ renewal: Renewal, map: ShardMap }]
  var proposals: Set[{ term: int, map: ShardMap }]
  // What every node knows: its map, and when its lease ends.
  var maps: int -> ShardMap
  var ends: int -> int

  pure val START: ShardMap = { version: 1, primary: 0, moving: false }

  action init = all {
    now' = 0,
    term' = 1,
    leaders' = Map(1 -> { granted: NODES.mapBy(_ => 0), map: START, proposed: false }),
    committed' = START,
    asked' = Set(),
    checked' = Set(),
    granted' = Set(),
    proposals' = Set(),
    maps' = NODES.mapBy(_ => START),
    ends' = NODES.mapBy(_ => 0),
  }

  action tick = all {
    now' = now + 1,
    term' = term, leaders' = leaders, committed' = committed, asked' = asked,
    checked' = checked, granted' = granted, proposals' = proposals, maps' = maps, ends' = ends,
  }

  // Messages stay in their sets, so they can arrive late, twice, or never.
  action ask(node: int): bool = all {
    asked' = asked.union(Set({ node: node, sent: now, version: maps.get(node).version })),
    now' = now, term' = term, leaders' = leaders, committed' = committed,
    checked' = checked, granted' = granted, proposals' = proposals, maps' = maps, ends' = ends,
  }

  // Only the newest leader gets a majority to agree.
  action check(renewal: Renewal): bool = all {
    checked' = checked.union(Set({ term: term, renewal: renewal })),
    now' = now, term' = term, leaders' = leaders, committed' = committed, asked' = asked,
    granted' = granted, proposals' = proposals, maps' = maps, ends' = ends,
  }

  // May happen long after the check, when another leader exists.
  action grant(request: { term: int, renewal: Renewal }): bool = {
    val leader = leaders.get(request.term)
    all {
      not(leader.proposed),
      granted' = granted.union(Set({ renewal: request.renewal, map: leader.map })),
      leaders' = leaders.set(request.term,
        { ...leader, granted: leader.granted.set(request.renewal.node, now) }),
      now' = now, term' = term, committed' = committed, asked' = asked,
      checked' = checked, proposals' = proposals, maps' = maps, ends' = ends,
    }
  }

  // A node learns the map before its lease grows. An older map changes nothing.
  action receive(grant: { renewal: Renewal, map: ShardMap }): bool = {
    val node = grant.renewal.node
    val end = grant.renewal.sent + LEASE
    all {
      maps' = if (grant.map.version > maps.get(node).version) maps.set(node, grant.map) else maps,
      ends' = if (end > ends.get(node)) ends.set(node, end) else ends,
      now' = now, term' = term, leaders' = leaders, committed' = committed, asked' = asked,
      checked' = checked, granted' = granted, proposals' = proposals,
    }
  }

  // A new leader acts as if every node got a lease just now.
  action elect = all {
    term' = term + 1,
    leaders' = leaders.put(term + 1,
      { granted: NODES.mapBy(_ => now), map: committed, proposed: false }),
    now' = now, committed' = committed, asked' = asked, checked' = checked,
    granted' = granted, proposals' = proposals, maps' = maps, ends' = ends,
  }

  // Moves the shard away from a node that has had no lease for long enough.
  action propose(by: int, node: int): bool = {
    val leader = leaders.get(by)
    all {
      not(leader.proposed),
      node != leader.map.primary,
      now - leader.granted.get(leader.map.primary) >= WAIT,
      leaders' = leaders.set(by, { ...leader, proposed: true }),
      proposals' = proposals.union(Set({
        term: by, map: { version: leader.map.version + 1, primary: node, moving: false }
      })),
      now' = now, term' = term, committed' = committed, asked' = asked,
      checked' = checked, granted' = granted, maps' = maps, ends' = ends,
    }
  }

  // Starts a planned move of the shard.
  action startMove(by: int): bool = {
    val leader = leaders.get(by)
    all {
      not(leader.proposed),
      not(leader.map.moving),
      leaders' = leaders.set(by, { ...leader, proposed: true }),
      proposals' = proposals.union(Set({
        term: by, map: { ...leader.map, version: leader.map.version + 1, moving: true }
      })),
      now' = now, term' = term, committed' = committed, asked' = asked,
      checked' = checked, granted' = granted, maps' = maps, ends' = ends,
    }
  }

  // Ends it. The request shows that the old primary has stopped, so there is no need to wait.
  action endMove(request: { term: int, renewal: Renewal }, node: int): bool = {
    val leader = leaders.get(request.term)
    all {
      not(leader.proposed),
      leader.map.moving,
      request.renewal.node == leader.map.primary,
      CHECK implies request.renewal.version == leader.map.version,
      leaders' = leaders.set(request.term, { ...leader, proposed: true }),
      proposals' = proposals.union(Set({
        term: request.term,
        map: { version: leader.map.version + 1, primary: node, moving: false }
      })),
      now' = now, term' = term, committed' = committed, asked' = asked,
      checked' = checked, granted' = granted, maps' = maps, ends' = ends,
    }
  }

  action commit(proposal: { term: int, map: ShardMap }): bool = {
    val leader = leaders.get(proposal.term)
    all {
      proposal.term == term,
      proposal.map.version == committed.version + 1,
      committed' = proposal.map,
      leaders' = leaders.set(term, { ...leader, map: proposal.map, proposed: false }),
      now' = now, term' = term, asked' = asked, checked' = checked, granted' = granted,
      proposals' = proposals, maps' = maps, ends' = ends,
    }
  }

  action step = any {
    tick,
    elect,
    nondet node = oneOf(NODES)
    ask(node),
    nondet renewal = oneOf(asked)
    check(renewal),
    nondet request = oneOf(checked)
    grant(request),
    nondet message = oneOf(granted)
    receive(message),
    nondet by = oneOf(leaders.keys())
    nondet node = oneOf(NODES)
    propose(by, node),
    nondet by = oneOf(leaders.keys())
    startMove(by),
    nondet request = oneOf(checked)
    nondet node = oneOf(NODES)
    endMove(request, node),
    nondet proposal = oneOf(proposals)
    commit(proposal),
  }

  def serves(node: int): bool = and {
    now < ends.get(node),
    maps.get(node).primary == node,
    not(maps.get(node).moving),
  }

  val onePrimary = NODES.filter(node => serves(node)).size() <= 1

  // Not a rule: shows that the model does move shards. A run must reach it.
  val moved = NODES.exists(node => node != START.primary and serves(node))
}

module safe {
  import lease(LEASE = 2, WAIT = 3, CHECK = true).*
}

// Breaks the rule on purpose. A run must find two primaries.
module hasty {
  import lease(LEASE = 3, WAIT = 1, CHECK = true).*
}

// Ends a move without knowing that the old primary has stopped.
module careless {
  import lease(LEASE = 2, WAIT = 3, CHECK = false).*
}
