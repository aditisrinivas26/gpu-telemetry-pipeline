package mq

// OpKind identifies a replicated broker state change.
type OpKind uint8

const (
	// OpCreate: a topic was created (NumPartitions, BufferSize).
	OpCreate OpKind = iota + 1
	// OpPublish: a message was enqueued at (Partition, Offset).
	OpPublish
	// OpAck: messages at (Partition, Offsets) were acknowledged.
	OpAck
)

// Op is one replicated broker state change; see Broker.SetReplicationHook.
type Op struct {
	Kind          OpKind
	Topic         string
	Partition     int
	Offset        uint64
	Offsets       []uint64
	Key           string
	Value         []byte
	NumPartitions int
	BufferSize    int
}

// StoredMessage is an unacknowledged message in a Snapshot.
type StoredMessage struct {
	Offset uint64
	Key    string
	Value  []byte
}

// PartitionSnapshot holds one partition's unacknowledged messages (offset
// order) and its last assigned offset.
type PartitionSnapshot struct {
	LastOffset uint64
	Messages   []StoredMessage
}

// TopicSnapshot is one topic in a Snapshot.
type TopicSnapshot struct {
	Name       string
	BufferSize int
	Partitions []PartitionSnapshot
}

// Snapshot is a broker's complete replicable state.
type Snapshot struct {
	Topics []TopicSnapshot
}

// Apply folds op into the snapshot - how a standby keeps its copy of the
// leader's state current between full snapshots.
func (s *Snapshot) Apply(op Op) {
	ts := s.topic(op.Topic)
	switch op.Kind {
	case OpCreate:
		if ts == nil {
			s.Topics = append(s.Topics, TopicSnapshot{Name: op.Topic, BufferSize: op.BufferSize, Partitions: make([]PartitionSnapshot, op.NumPartitions)})
		}
	case OpPublish:
		if ts == nil || op.Partition < 0 || op.Partition >= len(ts.Partitions) {
			return
		}
		p := &ts.Partitions[op.Partition]
		// Idempotent: a publish can be both in a snapshot and in the log
		// replayed after it (see Broker snapshot comments).
		for _, m := range p.Messages {
			if m.Offset == op.Offset {
				return
			}
		}
		p.Messages = append(p.Messages, StoredMessage{Offset: op.Offset, Key: op.Key, Value: op.Value})
		if op.Offset > p.LastOffset {
			p.LastOffset = op.Offset
		}
	case OpAck:
		if ts == nil || op.Partition < 0 || op.Partition >= len(ts.Partitions) {
			return
		}
		p := &ts.Partitions[op.Partition]
		done := make(map[uint64]bool, len(op.Offsets))
		for _, o := range op.Offsets {
			done[o] = true
		}
		kept := p.Messages[:0]
		for _, m := range p.Messages {
			if !done[m.Offset] {
				kept = append(kept, m)
			}
		}
		p.Messages = kept
	}
}

func (s *Snapshot) topic(name string) *TopicSnapshot {
	for i := range s.Topics {
		if s.Topics[i].Name == name {
			return &s.Topics[i]
		}
	}
	return nil
}

// PendingMessages counts unacknowledged messages in the snapshot.
func (s *Snapshot) PendingMessages() int {
	n := 0
	for _, t := range s.Topics {
		for _, p := range t.Partitions {
			n += len(p.Messages)
		}
	}
	return n
}
