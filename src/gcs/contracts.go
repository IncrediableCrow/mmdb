// Package gcs определяет согласование служебных команд P2.
package gcs

import (
	"context"
	"log/slog"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"

	"mmdb/protocol"
	"mmdb/src/foundation"
)

type Identity struct {
	Cluster             protocol.ClusterID
	Member              protocol.MemberID
	Epoch               protocol.MembershipEpoch
	Voters              [3]protocol.MemberID
	Version             uint32
	DevelopmentCapacity bool `json:",omitempty"`
	DynamicMembership   bool `json:",omitempty"`
	learner             protocol.MemberID
	allocated           [4]protocol.MemberID
}

type Config struct {
	// Канал ёмкости один принадлежит локальному worker и никогда не закрывается.
	CompletionWake                 chan<- struct{}
	VariantBTrial                  bool
	ExecutionTrial                 bool
	LeaderReadIndex, SingleClosure bool
	WaitRelease, SecondPublisher   bool
	OperationalTrial               bool
	ReleaseFreshnessTrial          bool
	Identity
	Bootstrap bool
	// Fixture разрешает только явный локальный эксперимент P2.
	Fixture bool
	// StorageTrial выбирает явную проверку persistent кандидата P3.
	StorageTrial        bool
	ForwardTransactions bool
	// Длительная локальная работа без собственного deadline сохраняет
	// ограниченное ожидание одного GCS agreement.
	TransactionTimeout time.Duration
	Logger             *slog.Logger
	// OutcomeArchive читает локальный проверенный сегмент вне Raft apply.
	OutcomeArchive          func(context.Context, OutcomeArchiveManifest) (*OutcomeArchiveIndex, error)
	InstallActiveArchive    ActiveArchiveInstaller
	SnapshotArchive         SnapshotArchiveLoader
	AcquireSnapshotArchive  func(context.Context, OutcomeArchivePublication) error
	SnapshotInstallObserver func(string)
	RecoveryCursorObserver  func(string)
}

type Batch struct {
	HardState *pb.HardState
	Entries   []*pb.Entry
	Snapshot  *pb.Snapshot
	MustSync  bool
}

// Storage принадлежит одному запущенному узлу. Save публикует единый Ready
// для raft.Storage до возврата. При MustSync ответ требует барьера backend.
// Fixtures могут моделировать барьер только в режиме Fixture.
type Storage interface {
	raft.Storage
	Identity() (Identity, error)
	Initialize(context.Context, Identity) error
	Save(context.Context, Batch) error
}

// Peer передаётся доверенным transport bridge после установления личности.
type Peer struct {
	Cluster protocol.ClusterID
	Member  protocol.MemberID
	Epoch   protocol.MembershipEpoch
	Version uint32
}

const MaxMessageBytes = 64 << 10

// Transport владеет очередями и соединениями. TrySend не ждёт сеть или очередь.
// При успехе transport владеет message. При заполнении или недоступности
// сообщает ошибку. Отмена передаётся из жизненного цикла узла.
type Transport interface {
	TrySend(context.Context, Peer, *pb.Message) error
}

type Capabilities struct {
	ServiceCommands bool
	Durable         bool
	DistributedSQL  bool
	ReadIndex       bool
	Snapshots       bool
}

type Status struct {
	Epoch          protocol.MembershipEpoch
	ErrorClass     foundation.Kind
	TransportDrops uint64
	Member         protocol.MemberID
	Term           uint64
	Leader         protocol.MemberID
	Role           string
	Committed      uint64
	Applied        uint64
	Pending        int
	PendingAppend  int
	PendingApply   int
	Protocol       uint32
	State          string
	Storage        string
	Transport      string
	LastApply      time.Duration
	Caps           Capabilities
}
