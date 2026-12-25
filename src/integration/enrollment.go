package integration

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	pb "go.etcd.io/raft/v3/raftpb"

	"mmdb/protocol"
	"mmdb/src/gcs"
)

type enrollmentChallenge struct {
	Enrollment gcs.LearnerEnrollment
	Nonce      string
}

func enrollmentCertificate(der []byte) string {
	sum := sha256.Sum256(der)
	return hex.EncodeToString(sum[:])
}

func (p *peerNetwork) serveLearnerEnrollment(w http.ResponseWriter, r *http.Request) {
	peer, ok := p.authenticate(r)
	var challenge enrollmentChallenge
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024))
	decoder.DisallowUnknownFields()
	if !ok || decoder.Decode(&challenge) != nil || decoder.Decode(new(json.RawMessage)) != io.EOF ||
		peer.Member != challenge.Enrollment.Member || (len(challenge.Nonce) < 26 || len(challenge.Nonce) > 128) {
		http.Error(w, "неверный запрос enrollment", http.StatusForbidden)
		return
	}
	link := p.link(peer.Member)
	if link == nil || link.address != challenge.Enrollment.Endpoint ||
		link.binding.Certificate != challenge.Enrollment.Certificate || !p.hasBinding(r.TLS.PeerCertificates[0], peer.Member, link.binding) {
		http.Error(w, "endpoint или сертификат расходится с enrollment", http.StatusForbidden)
		return
	}
	node := p.self.node.Load()
	ctx, cancel := context.WithTimeout(r.Context(), p.r.c.timeout())
	defer cancel()
	if node == nil || node.ConfirmLearnerEnrollment(ctx, challenge.Enrollment) != nil {
		http.Error(w, "назначение learner не подтверждено", http.StatusConflict)
		return
	}
	_ = json.NewEncoder(w).Encode(challenge)
}

func (p *peerNetwork) confirmFirstSnapshot(ctx context.Context, sender protocol.MemberID, enrollment gcs.LearnerEnrollment, snap *pb.Snapshot) error {
	if err := gcs.CheckEnrollmentSnapshot(p.r.c.id(p.self.spec), enrollment, sender, snap); err != nil {
		return err
	}
	challenge := enrollmentChallenge{Enrollment: enrollment, Nonce: rand.Text()}
	body, err := json.Marshal(challenge)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, p.r.c.timeout())
	defer cancel()
	result := make(chan error, len(enrollment.Survivors))
	for _, voter := range enrollment.Survivors {
		link := p.link(voter)
		if link == nil {
			return errors.New("отсутствует deployment endpoint из enrollment")
		}
		go func() {
			result <- p.confirmEnrollment(ctx, link, body, challenge)
		}()
	}
	for range enrollment.Survivors {
		if err := <-result; err != nil {
			return err
		}
	}
	return nil
}

func (p *peerNetwork) confirmEnrollment(ctx context.Context, link *peerLink, body []byte, challenge enrollmentChallenge) error {
	reply, err := p.request(ctx, link, "/v1/learner-enrollment", body)
	if err != nil {
		return err
	}
	defer reply.Body.Close()
	var confirmed enrollmentChallenge
	decoder := json.NewDecoder(io.LimitReader(reply.Body, 1025))
	if reply.StatusCode != http.StatusOK || decoder.Decode(&confirmed) != nil ||
		decoder.Decode(new(json.RawMessage)) != io.EOF || confirmed != challenge {
		return errors.New("voter не подтвердил текущее назначение learner")
	}
	return nil
}
