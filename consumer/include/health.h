// consumer/include/health.h
#pragma once

// Readiness, liveness, and the tiny HTTP server the kubelet and the scraper talk
// to. Bound to the pod network only; there is no auth here and there should be
// nothing worth authing.

#include <atomic>

namespace dlp {

// State feeds, called from the poll and rebalance paths.
void set_broker_connected(bool v);
void set_assigned_partitions(int n);
void mark_poll();       // poll loop ticked; liveness watches this
void begin_shutdown();  // flips readiness false before the group leave

// Ready = connected AND at least one partition assigned.
//
// Connected with zero partitions is a consumer doing no work. Reporting ready
// there breaks three things: a rolling update kills the next old pod while the
// group is still rebalancing, so churn compounds; HPA sees healthy replicas while
// lag climbs; and the rebalance window, when every member briefly holds an empty
// assignment, is exactly the moment in-flight work is being handed over and is
// worth surfacing. Draining flips this false first, pulling the pod out of
// rotation before it leaves the group.
bool is_ready();

// Live = the poll loop ticked recently. Deliberately dumber than readiness:
// anything broker-shaped here would restart every replica during a broker outage
// and turn a recoverable outage into a group-wide crashloop.
bool is_live();

// Serves /readyz, /livez, /metrics. Blocks until `running` goes false and the
// next connection arrives, so run it on its own thread: probes must keep
// answering even when the hot path is wedged, which is the case they exist for.
void run_health_server(int port, const std::atomic<bool>& running);

}  // namespace dlp
