// Package proto defines the cluster metadata and every request/response
// exchanged between producers, consumers, brokers and the ownership service.
package proto

import (
	"fmt"
	"slices"
)

// Error codes (rpc.Error.Code).
const (
	ErrNotLeader         = "NotLeader"         // metadata node or broker is not the leader; Hint may name it
	ErrNoLeader          = "NoLeader"          // no metadata leader elected right now
	ErrStaleEpoch        = "StaleEpoch"        // request carries an old leader epoch
	ErrLeaseExpired      = "LeaseExpired"      // broker lost contact with the ownership service; refuses to lead
	ErrNotEnoughReplicas = "NotEnoughReplicas" // ISR smaller than min.insync for acks=all
	ErrTimeout           = "Timeout"           // not committed in time; the producer may retry (at-least-once)
	ErrOutOfRange        = "OffsetOutOfRange"
	ErrIllegalGeneration = "IllegalGeneration" // consumer-group commit from an old generation
	ErrNotAssigned       = "NotAssigned"       // commit for a partition the member does not own
	ErrUnknown           = "UnknownTopicOrPartition"
	ErrBackpressure      = "Backpressure"       // too many uncommitted records on this partition; retry after RetryAfter
	ErrOutOfOrderSeq     = "OutOfOrderSequence" // idempotent producer sent a sequence gap or an overlapping batch
)

// TP names one partition.
type TP struct {
	Topic     string `json:"topic"`
	Partition int    `json:"partition"`
}

func (tp TP) String() string { return fmt.Sprintf("%s-%d", tp.Topic, tp.Partition) }

// ---------------------------------------------------------------- metadata (Raft state)

// Broker is a registered broker. Incarnation changes on every restart, which
// lets the ownership service move leadership away from a broker that crashed
// and came back before its lease ran out.
type Broker struct {
	ID          int    `json:"id"`
	Addr        string `json:"addr"`
	Incarnation int64  `json:"incarnation"`
}

// Partition is the replicated ownership record of one partition.
type Partition struct {
	TP       TP     `json:"tp"`
	Replicas []int  `json:"replicas"` // preference order
	Leader   int    `json:"leader"`   // -1 = offline (no in-sync replica alive)
	Epoch    uint64 `json:"epoch"`    // leader epoch, +1 on every leader change
	ISR      []int  `json:"isr"`      // in-sync replicas (includes the leader)
}

// Group is a consumer group's membership, assignment and committed offsets.
type Group struct {
	Topic      string           `json:"topic"`
	Assignor   string           `json:"assignor"` // range | roundrobin | sticky
	Generation uint64           `json:"generation"`
	Members    []string         `json:"members"`    // sorted
	Assignment map[string][]int `json:"assignment"` // member -> partitions
	Offsets    map[int]int64    `json:"offsets"`    // partition -> next offset to consume
}

// Metadata is the whole state machine of the ownership service.
type Metadata struct {
	Version    uint64            `json:"version"`
	Brokers    map[int]Broker    `json:"brokers"`
	Topics     map[string]int    `json:"topics"` // topic -> partition count
	Partitions []Partition       `json:"partitions"`
	Groups     map[string]*Group `json:"groups"`
}

// Partition returns the record for tp, or nil.
func (m *Metadata) Partition(tp TP) *Partition {
	for i := range m.Partitions {
		if m.Partitions[i].TP == tp {
			return &m.Partitions[i]
		}
	}
	return nil
}

// BrokerAddr returns a broker's address ("" if unknown).
func (m *Metadata) BrokerAddr(id int) string { return m.Brokers[id].Addr }

// InISR reports whether broker id is in p's ISR.
func (p *Partition) InISR(id int) bool { return slices.Contains(p.ISR, id) }

// ---------------------------------------------------------------- ownership-service API

type Empty struct{}

type CreateTopicReq struct {
	Topic       string `json:"topic"`
	Partitions  int    `json:"partitions"`
	Replication int    `json:"replication"`
}

type BrokerHeartbeatReq struct {
	ID          int    `json:"id"`
	Addr        string `json:"addr"`
	Incarnation int64  `json:"incarnation"`
	Version     uint64 `json:"version"` // metadata version the broker has
}

type BrokerHeartbeatResp struct {
	Metadata *Metadata `json:"metadata,omitempty"` // only when newer than req.Version
}

// AlterISRReq is accepted only from the current leader at the current epoch.
type AlterISRReq struct {
	TP     TP     `json:"tp"`
	Leader int    `json:"leader"`
	Epoch  uint64 `json:"epoch"`
	ISR    []int  `json:"isr"`
}

type JoinReq struct {
	Group    string `json:"group"`
	Topic    string `json:"topic"`
	Member   string `json:"member"`
	Assignor string `json:"assignor,omitempty"` // used only when the join creates the group
}

// MemberState is what a member needs to know about its group.
type MemberState struct {
	Generation uint64        `json:"generation"`
	Partitions []int         `json:"partitions"`
	Offsets    map[int]int64 `json:"offsets"` // committed offsets of Partitions
}

type GroupHeartbeatReq struct {
	Group  string `json:"group"`
	Member string `json:"member"`
}

type LeaveReq struct {
	Group  string `json:"group"`
	Member string `json:"member"`
}

type CommitReq struct {
	Group      string        `json:"group"`
	Member     string        `json:"member"`
	Generation uint64        `json:"generation"`
	Offsets    map[int]int64 `json:"offsets"`
}

type GroupReq struct {
	Group string `json:"group"`
}

type MetaStatus struct {
	ID       int    `json:"id"`
	Role     string `json:"role"`
	Term     uint64 `json:"term"`
	LeaderID int    `json:"leaderId"`
	Commit   uint64 `json:"commit"`
	Version  uint64 `json:"version"`
}

// ---------------------------------------------------------------- broker API

type Record struct {
	Offset int64  `json:"offset"`
	Epoch  uint64 `json:"epoch"`
	Key    string `json:"key"`
	Value  string `json:"value"`
	Ts     int64  `json:"ts"` // producer time, unix ns
	// PID and Seq identify the record for idempotent producers (PID 0 = not
	// idempotent). They are stored with the record, so every replica, and any
	// future leader, can rebuild the de-duplication state from its own log.
	PID int64 `json:"pid,omitempty"`
	Seq int64 `json:"seq,omitempty"`
	// Last marks the final record of a produced batch. Replication never
	// cuts a batch in the middle, so a replica (and any future leader) holds
	// whole batches and can de-duplicate a retried batch exactly.
	Last bool `json:"last,omitempty"`
}

type KV struct {
	Key   string `json:"key"`
	Value string `json:"value"`
	Ts    int64  `json:"ts"`
}

// ProduceReq appends a batch to one partition. Acks: -1 = all in-sync
// replicas (commit), 1 = leader only.
//
// An idempotent producer sets ProducerID (non-zero) and BaseSeq, the sequence
// number of the first record; record i carries BaseSeq+i. A batch whose
// sequences were already appended is acknowledged at its original offsets
// without being written again.
type ProduceReq struct {
	TP         TP    `json:"tp"`
	Records    []KV  `json:"records"`
	Acks       int   `json:"acks"`
	TimeoutMs  int   `json:"timeoutMs"`
	ProducerID int64 `json:"producerId,omitempty"`
	BaseSeq    int64 `json:"baseSeq,omitempty"`
}

type ProduceResp struct {
	BaseOffset int64 `json:"baseOffset"`
	Duplicate  bool  `json:"duplicate,omitempty"` // the batch was already stored; nothing was appended
}

// FetchReq serves both consumers (ReplicaID 0: only records below the high
// watermark) and followers (ReplicaID > 0, with the leader epoch they follow).
type FetchReq struct {
	TP         TP     `json:"tp"`
	Offset     int64  `json:"offset"`
	MaxRecords int    `json:"maxRecords"`
	WaitMs     int    `json:"waitMs"`
	ReplicaID  int    `json:"replicaId,omitempty"`
	Epoch      uint64 `json:"epoch,omitempty"`
}

type FetchResp struct {
	Records  []Record `json:"records"`
	HW       int64    `json:"hw"`
	LEO      int64    `json:"leo"`
	LogStart int64    `json:"logStart"` // first offset still on disk (retention may have deleted older ones)
}

// EpochEndReq asks the leader where epoch Epoch ends in its log (Kafka's
// OffsetForLeaderEpoch). A new follower truncates anything past that point.
type EpochEndReq struct {
	TP          TP     `json:"tp"`
	Epoch       uint64 `json:"epoch"`
	LeaderEpoch uint64 `json:"leaderEpoch"`
}

type EpochEndResp struct {
	Epoch     uint64 `json:"epoch"` // largest epoch <= requested present in the leader's log
	EndOffset int64  `json:"endOffset"`
	LogStart  int64  `json:"logStart"` // leader's first retained offset
}

type ReplicaStatus struct {
	TP       TP     `json:"tp"`
	Role     string `json:"role"` // leader | follower | offline
	Epoch    uint64 `json:"epoch"`
	LEO      int64  `json:"leo"`
	HW       int64  `json:"hw"`
	LogStart int64  `json:"logStart"`
	Segments int    `json:"segments"`
	Bytes    int64  `json:"bytes"`
	ISR      []int  `json:"isr,omitempty"`
	Digest   string `json:"digest,omitempty"` // hash of records below DigestAt
	DigestAt int64  `json:"digestAt,omitempty"`
}

type BrokerStatusReq struct {
	Digest     bool  `json:"digest"`
	DigestAt   int64 `json:"digestAt"`   // 0 = HW
	DigestFrom int64 `json:"digestFrom"` // 0 = start of the log
}

type BrokerStatus struct {
	ID         int             `json:"id"`
	LeaseValid bool            `json:"leaseValid"`
	Replicas   []ReplicaStatus `json:"replicas"`
}
