// Package cluster runs the ownership service, brokers and consumer workers as
// real local processes. Kill = SIGKILL (crash); Pause/Resume = SIGSTOP/SIGCONT.
package cluster

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"kafkalog/internal/client"
	"kafkalog/internal/proto"
	"kafkalog/internal/rpc"
)

type Cluster struct {
	BinDir      string
	Dir         string
	MetaAddrs   map[int]string
	BrokerAddrs map[int]string
	BrokerArgs  []string

	procs map[string]*exec.Cmd // "meta1", "broker2", consumer names
	Meta  *client.Meta
}

// New describes 3 metadata nodes on base+1..3 and n brokers on base+11...
func New(binDir, dir string, brokers, base int, brokerArgs ...string) *Cluster {
	c := &Cluster{BinDir: binDir, Dir: dir, MetaAddrs: map[int]string{}, BrokerAddrs: map[int]string{},
		BrokerArgs: brokerArgs, procs: map[string]*exec.Cmd{}}
	for id := 1; id <= 3; id++ {
		c.MetaAddrs[id] = fmt.Sprintf("127.0.0.1:%d", base+id)
	}
	for id := 1; id <= brokers; id++ {
		c.BrokerAddrs[id] = fmt.Sprintf("127.0.0.1:%d", base+10+id)
	}
	c.Meta = client.NewMeta(c.metaList())
	return c
}

func (c *Cluster) metaList() []string {
	var out []string
	for id := 1; id <= len(c.MetaAddrs); id++ {
		out = append(out, c.MetaAddrs[id])
	}
	return out
}

func (c *Cluster) start(name, bin string, args ...string) error {
	if err := os.MkdirAll(c.Dir, 0o755); err != nil {
		return err
	}
	logf, err := os.OpenFile(filepath.Join(c.Dir, name+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	cmd := exec.Command(filepath.Join(c.BinDir, bin), args...)
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		return err
	}
	c.procs[name] = cmd
	return nil
}

func (c *Cluster) StartMeta(id int) error {
	var peers []string
	for i := 1; i <= len(c.MetaAddrs); i++ {
		peers = append(peers, fmt.Sprintf("%d=%s", i, c.MetaAddrs[i]))
	}
	return c.start(fmt.Sprintf("meta%d", id), "metad", "-id", fmt.Sprint(id), "-peers", strings.Join(peers, ","),
		"-data", filepath.Join(c.Dir, fmt.Sprintf("meta%d", id)))
}

func (c *Cluster) StartBroker(id int) error {
	args := append([]string{"-id", fmt.Sprint(id), "-addr", c.BrokerAddrs[id], "-meta", strings.Join(c.metaList(), ","),
		"-data", filepath.Join(c.Dir, fmt.Sprintf("broker%d", id))}, c.BrokerArgs...)
	return c.start(fmt.Sprintf("broker%d", id), "broker", args...)
}

// StartConsumer launches a consumer worker and returns its sink path.
func (c *Cluster) StartConsumer(name, group, topic string, extra ...string) (string, error) {
	sink := filepath.Join(c.Dir, name+".sink")
	args := append([]string{"-meta", strings.Join(c.metaList(), ","), "-group", group, "-topic", topic, "-id", name, "-sink", sink}, extra...)
	return sink, c.start(name, "consumer", args...)
}

// StartAll launches the ownership service and all brokers, and waits until
// every broker is registered.
func (c *Cluster) StartAll() error {
	for id := range c.MetaAddrs {
		if err := c.StartMeta(id); err != nil {
			return err
		}
	}
	for id := range c.BrokerAddrs {
		if err := c.StartBroker(id); err != nil {
			return err
		}
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		md, err := c.Meta.Metadata(time.Second)
		if err == nil && len(md.Brokers) == len(c.BrokerAddrs) {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("brokers did not register")
}

func (c *Cluster) signal(name string, sig syscall.Signal) {
	if cmd := c.procs[name]; cmd != nil {
		_ = cmd.Process.Signal(sig)
	}
}

// Kill crashes a process (SIGKILL).
func (c *Cluster) Kill(name string) {
	if cmd := c.procs[name]; cmd != nil {
		_ = cmd.Process.Signal(syscall.SIGCONT)
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		delete(c.procs, name)
	}
}

func (c *Cluster) Pause(name string)  { c.signal(name, syscall.SIGSTOP) }
func (c *Cluster) Resume(name string) { c.signal(name, syscall.SIGCONT) }

// Stop asks a process to exit cleanly (SIGTERM) and waits.
func (c *Cluster) Stop(name string) {
	cmd := c.procs[name]
	if cmd == nil {
		return
	}
	_ = cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		<-done
	}
	delete(c.procs, name)
}

// WaitExit waits for a process that exits by itself.
func (c *Cluster) WaitExit(name string, timeout time.Duration) bool {
	cmd := c.procs[name]
	if cmd == nil {
		return true
	}
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	select {
	case <-done:
		delete(c.procs, name)
		return true
	case <-time.After(timeout):
		return false
	}
}

func (c *Cluster) StopAll() {
	for name := range c.procs {
		c.Kill(name)
	}
}

func (c *Cluster) Running(name string) bool { return c.procs[name] != nil }

func (c *Cluster) MetaStatus(id int) (proto.MetaStatus, error) {
	var st proto.MetaStatus
	err := rpc.CallT(c.MetaAddrs[id], "/meta/status", 500*time.Millisecond, &proto.Empty{}, &st)
	return st, err
}

// MetaLeader returns the id of the ownership-service leader (0 if none).
func (c *Cluster) MetaLeader() int {
	for id := range c.MetaAddrs {
		if st, err := c.MetaStatus(id); err == nil && st.Role == "leader" {
			return id
		}
	}
	return 0
}

func (c *Cluster) BrokerStatus(id int, digest bool, at int64) (proto.BrokerStatus, error) {
	return c.BrokerStatusFrom(id, digest, 0, at)
}

// BrokerStatusFrom is BrokerStatus with the digest taken over [from, at).
func (c *Cluster) BrokerStatusFrom(id int, digest bool, from, at int64) (proto.BrokerStatus, error) {
	var st proto.BrokerStatus
	err := rpc.CallT(c.BrokerAddrs[id], "/status", 2*time.Second, &proto.BrokerStatusReq{Digest: digest, DigestAt: at, DigestFrom: from}, &st)
	return st, err
}

// Metrics fetches GET /metrics of a running process, e.g. "broker2" or "meta1".
func (c *Cluster) Metrics(name string) (map[string]any, error) {
	var addr string
	switch {
	case strings.HasPrefix(name, "meta"):
		id, _ := strconv.Atoi(strings.TrimPrefix(name, "meta"))
		addr = c.MetaAddrs[id]
	case strings.HasPrefix(name, "broker"):
		id, _ := strconv.Atoi(strings.TrimPrefix(name, "broker"))
		addr = c.BrokerAddrs[id]
	}
	return client.Metrics(addr)
}

// SumCounter adds up one counter over every running broker.
func (c *Cluster) SumCounter(counter string) int64 {
	var total int64
	for id := range c.BrokerAddrs {
		m, err := c.Metrics(fmt.Sprintf("broker%d", id))
		if err != nil {
			continue
		}
		if cs, ok := m["counters"].(map[string]any); ok {
			if v, ok := cs[counter].(float64); ok {
				total += int64(v)
			}
		}
	}
	return total
}

// WaitHealthy waits until every partition of topic has a leader and a full ISR.
func (c *Cluster) WaitHealthy(topic string, isr int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		md, err := c.Meta.Metadata(time.Second)
		ok := err == nil && md.Topics[topic] > 0
		if ok {
			for _, p := range md.Partitions {
				if p.TP.Topic == topic && (p.Leader < 0 || len(p.ISR) != isr || !c.leading(p)) {
					ok = false
				}
			}
		}
		if ok {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("%s not healthy within %v", topic, timeout)
}

// leading reports whether the partition's leader broker has applied the
// metadata and acts as leader (brokers learn metadata on their next heartbeat).
func (c *Cluster) leading(p proto.Partition) bool {
	st, err := c.BrokerStatus(p.Leader, false, 0)
	if err != nil {
		return false
	}
	for _, r := range st.Replicas {
		if r.TP == p.TP && r.Role == "leader" && r.Epoch == p.Epoch {
			return true
		}
	}
	return false
}

// WaitConverged waits until all running brokers hold identical records below
// a common HW for every partition of topic, and returns the per-partition HW.
func (c *Cluster) WaitConverged(topic string, timeout time.Duration) (map[int]int64, error) {
	deadline := time.Now().Add(timeout)
	var why string
	for time.Now().Before(deadline) {
		type view struct {
			leo, hw int64
		}
		views := map[int][]view{}
		running := 0
		for id := range c.BrokerAddrs {
			if !c.Running(fmt.Sprintf("broker%d", id)) {
				continue
			}
			running++
			st, err := c.BrokerStatus(id, false, 0)
			if err != nil {
				continue
			}
			for _, r := range st.Replicas {
				if r.TP.Topic == topic {
					views[r.TP.Partition] = append(views[r.TP.Partition], view{r.LEO, r.HW})
				}
			}
		}
		ok := len(views) > 0
		hws := map[int]int64{}
		for p, vs := range views {
			if len(vs) != running {
				ok, why = false, fmt.Sprintf("partition %d: %d of %d replicas", p, len(vs), running)
				continue
			}
			for _, v := range vs {
				if v != vs[0] || v.hw != v.leo {
					ok, why = false, fmt.Sprintf("partition %d: %v", p, vs)
				}
			}
			hws[p] = vs[0].hw
		}
		if ok {
			// Same length and HW everywhere: now compare contents. Retention may
			// have trimmed replicas differently, so compare from the highest log start.
			var from int64
			for id := range c.BrokerAddrs {
				if st, err := c.BrokerStatus(id, false, 0); err == nil {
					for _, r := range st.Replicas {
						if r.TP.Topic == topic {
							from = max(from, r.LogStart)
						}
					}
				}
			}
			digests := map[int]string{}
			for id := range c.BrokerAddrs {
				if !c.Running(fmt.Sprintf("broker%d", id)) {
					continue
				}
				st, err := c.BrokerStatusFrom(id, true, from, 0)
				if err != nil {
					ok = false
					break
				}
				for _, r := range st.Replicas {
					if r.TP.Topic != topic {
						continue
					}
					if d, seen := digests[r.TP.Partition]; seen && d != r.Digest {
						return nil, fmt.Errorf("partition %d: replicas have different contents", r.TP.Partition)
					}
					digests[r.TP.Partition] = r.Digest
				}
			}
			if ok {
				return hws, nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return nil, fmt.Errorf("%s did not converge: %s", topic, why)
}
