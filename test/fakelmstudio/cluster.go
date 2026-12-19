package fakelmstudio

import "testing"

// Cluster is a set of fake nodes running at once.
//
// Every node binds 127.0.0.1:0, so an arbitrary number can coexist without the
// caller allocating ports. That is what lets the routing suites assert "node-1
// received all ten and node-2 received none" rather than settling
// for a single-node smoke test.
type Cluster struct {
	byName map[string]*Node
	Nodes  []*Node
}

// NewCluster starts one node per config and registers cleanup with t.
func NewCluster(t testing.TB, configs ...Config) *Cluster {
	t.Helper()

	c := &Cluster{
		Nodes:  make([]*Node, 0, len(configs)),
		byName: make(map[string]*Node, len(configs)),
	}
	for _, cfg := range configs {
		n := New(t, cfg)
		if _, clash := c.byName[n.Name()]; clash {
			t.Fatalf("fakelmstudio: duplicate node name %q in cluster", n.Name())
		}
		c.Nodes = append(c.Nodes, n)
		c.byName[n.Name()] = n
	}
	return c
}

// URLs returns every node's base address, in configuration order.
func (c *Cluster) URLs() []string {
	out := make([]string, 0, len(c.Nodes))
	for _, n := range c.Nodes {
		out = append(out, n.URL())
	}
	return out
}

// Node looks up a node by its configured name.
func (c *Cluster) Node(name string) *Node { return c.byName[name] }

// TotalChatRequests sums chat completions across the cluster.
func (c *Cluster) TotalChatRequests() int {
	total := 0
	for _, n := range c.Nodes {
		total += n.ChatRequestCount()
	}
	return total
}

// ChatRequestsByNode maps node name to chat completions received, which is the
// shape routing assertions want.
func (c *Cluster) ChatRequestsByNode() map[string]int {
	out := make(map[string]int, len(c.Nodes))
	for _, n := range c.Nodes {
		out[n.Name()] = n.ChatRequestCount()
	}
	return out
}

// ResetRequests clears every node's recorded request log.
func (c *Cluster) ResetRequests() {
	for _, n := range c.Nodes {
		n.ResetRequests()
	}
}

// Close shuts every node down. Individual nodes also self-clean via t.Cleanup.
func (c *Cluster) Close() {
	for _, n := range c.Nodes {
		n.Close()
	}
}
