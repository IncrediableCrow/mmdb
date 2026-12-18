package integration

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"mmdb/protocol"
	"mmdb/src/gcs"
)

type testPeerTransport func(*http.Request) (*http.Response, error)

func (f testPeerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestPeerHeartbeatProgressAndRevocation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &cluster{ctx: ctx, log: slog.New(slog.NewTextHandler(io.Discard, nil)), c: Config{TickMS: 200}}
	p := &peerNetwork{r: r, self: &memberRuntime{}, peers: make(map[protocol.MemberID]*peerLink)}
	linkCtx, revoke := context.WithCancel(ctx)
	defer revoke()
	appendStarted := make(chan struct{})
	appendStopped := make(chan struct{})
	laterAppend := make(chan struct{})
	snapshot := make(chan struct{})
	heartbeat := make(chan struct{})
	transport := testPeerTransport(func(req *http.Request) (*http.Response, error) {
		raw, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		var message pb.Message
		if err = proto.Unmarshal(raw, &message); err != nil {
			return nil, err
		}
		switch message.GetType() {
		case pb.MsgApp:
			if message.GetIndex() == 2 {
				close(laterAppend)
				<-req.Context().Done()
				return nil, req.Context().Err()
			}
			close(appendStarted)
			<-req.Context().Done()
			close(appendStopped)
			return nil, req.Context().Err()
		case pb.MsgHeartbeat:
			close(heartbeat)
		case pb.MsgSnap:
			close(snapshot)
		}
		return &http.Response{StatusCode: http.StatusNoContent, Body: io.NopCloser(strings.NewReader(""))}, nil
	})
	link := &peerLink{ctx: linkCtx, cancel: revoke, address: "fixture",
		client: &http.Client{}, raft: &http.Client{Transport: transport},
		normal: make(chan peerFrame, 1), replication: make(chan peerFrame, 1), forward: make(chan peerFrame, 1), heartbeat: make(chan peerFrame, 1), snapshots: make(chan peerFrame, 1)}
	p.peers[2] = link
	p.startLink(2, link)
	defer r.wg.Wait()
	defer link.close()

	wait := func(signal <-chan struct{}, failure string) {
		t.Helper()
		select {
		case <-signal:
		case <-time.After(time.Second):
			t.Fatal(failure)
		}
	}
	send := func(kind pb.MessageType) error {
		return p.TrySend(ctx, gcs.Peer{Member: 2}, &pb.Message{Type: kind.Enum()})
	}
	if err := send(pb.MsgApp); err != nil {
		t.Fatal(err)
	}
	wait(appendStarted, "Append не начат")
	if err := p.TrySend(ctx, gcs.Peer{Member: 2}, &pb.Message{Type: pb.MsgApp.Enum(), Index: proto.Uint64(2)}); err != nil {
		t.Fatal(err)
	}
	wait(laterAppend, "следующий Append ждёт первый RPC")
	if err := send(pb.MsgApp); err != nil {
		t.Fatal(err)
	}
	if err := send(pb.MsgApp); err == nil {
		t.Fatal("переполненная очередь приняла Append")
	}
	if err := send(pb.MsgHeartbeat); err != nil {
		t.Fatal(err)
	}
	wait(heartbeat, "heartbeat ждёт освобождения очереди Append")
	if err := send(pb.MsgSnap); err != nil {
		t.Fatal(err)
	}
	wait(snapshot, "snapshot ждёт освобождения очереди Append")

	select {
	case <-appendStopped:
		t.Fatal("Append завершился до revocation")
	default:
	}
	link.close()
	wait(appendStopped, "revocation не отменила Append")
	if err := send(pb.MsgHeartbeat); err == nil {
		t.Fatal("отозванный маршрут принял heartbeat")
	}
}
