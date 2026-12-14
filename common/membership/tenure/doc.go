// Package tenure provides Temporal's membership on tenure (github.com/hmdsefi/tenure): each
// host joins tenure gossip or Kubernetes membership, and every service's hosts place keys with
// rendezvous or Ringpop-compatible placement, behind membership.Monitor and
// membership.ServiceResolver. It is selected by global.membership.provider "tenure".
//
// tenure provides membership and placement only. History shards keep Temporal's own rangeID
// fencing: no tenure space, node, store or tenure resolver is used.
package tenure
