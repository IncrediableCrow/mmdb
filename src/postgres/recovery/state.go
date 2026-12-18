package recovery

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"mmdb/protocol"
)

type identity struct {
	Generation       string
	SystemIdentifier string
	Inherited        uint64
	Baseline         string `json:",omitempty"`
	AdoptedPosition  uint64 `json:",omitempty"`
}

type restoreIntent struct {
	ID         string
	Target     identity
	Prior      string
	Checkpoint string
}

type durableState struct {
	Version  int
	Cluster  protocol.ClusterID
	Member   protocol.MemberID
	Epoch    protocol.MembershipEpoch
	Database string
	Recovery uint64
	Current  *identity
	Pending  *restoreIntent
}

func atomicWrite(dir, name string, body []byte) error {
	return atomicWriteAt(dir, name, body, nil)
}

func atomicWriteAt(dir, name string, body []byte, cut func(string)) error {
	f, err := os.CreateTemp(dir, ".pending-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, writeErr := f.Write(body)
	if err := errors.Join(writeErr, f.Sync(), f.Close()); err != nil {
		return err
	}
	if cut != nil {
		cut("before-rename")
	}
	if err := os.Rename(f.Name(), filepath.Join(dir, name)); err != nil {
		return err
	}
	if cut != nil {
		cut("after-rename")
	}
	parent, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := errors.Join(parent.Sync(), parent.Close()); err != nil {
		return err
	}
	if cut != nil {
		cut("after-fsync")
	}
	return nil
}

func validGeneration(s string) bool {
	return s != "" && len(s) <= 96 && !strings.ContainsAny(s, " \t\r\n\x00")
}

func validSystemIdentifier(s string) bool {
	id, err := strconv.ParseUint(s, 10, 64)
	return err == nil && id != 0 && strconv.FormatUint(id, 10) == s
}

// Локальная аренда также сериализует goroutines на ФС, где flock связан
// с процессом. Межпроцессная сериализация использует стабильный inode.
var stateLeases sync.Map

type stateLease struct {
	file *os.File
	dir  string
}

func (l *stateLease) Close() error {
	err := l.file.Close()
	stateLeases.Delete(l.dir)
	return err
}

func (c *Controller) lockState() (*stateLease, durableState, error) {
	return c.lockRecoveryState(false)
}

func (c *Controller) lockRecoveryState(allowPrior bool) (*stateLease, durableState, error) {
	if _, occupied := stateLeases.LoadOrStore(c.stateDir, struct{}{}); occupied {
		return nil, durableState{}, problem(NotReady, "recovery.state.busy", nil)
	}
	fd, err := syscall.Open(filepath.Join(c.stateDir, "recovery.lock"), syscall.O_RDWR|syscall.O_CREAT|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		stateLeases.Delete(c.stateDir)
		return nil, durableState{}, problem(Failed, "recovery.state.lock", err)
	}
	lease := &stateLease{os.NewFile(uintptr(fd), "recovery.lock"), c.stateDir}
	if err = syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lease.Close()
		return nil, durableState{}, problem(NotReady, "recovery.state.busy", err)
	}
	state, err := c.readStateForEpoch(allowPrior)
	if err != nil {
		_ = c.invalidate()
		lease.Close()
		return nil, state, err
	}
	return lease, state, nil
}

func (c *Controller) readStateForEpoch(allowPrior bool) (durableState, error) {
	blank := durableState{Version: 1, Cluster: c.pg.Cluster, Member: c.pg.Origin.Member, Epoch: c.pg.Origin.Epoch, Database: c.pg.Database}
	var state durableState
	f, err := os.Open(filepath.Join(c.stateDir, "recovery.json"))
	if errors.Is(err, os.ErrNotExist) {
		return blank, nil
	}
	if err != nil {
		return state, problem(Failed, "recovery.state.read", err)
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil || len(raw) > 4096 || json.Unmarshal(raw, &state) != nil {
		return state, problem(Failed, "recovery.state.format", err)
	}
	encoded, _ := json.Marshal(state)
	if !bytes.Equal(encoded, raw) || state.Version != blank.Version || state.Cluster != blank.Cluster || state.Member != blank.Member ||
		state.Epoch != blank.Epoch && (!allowPrior || state.Epoch == 0 || state.Epoch >= blank.Epoch ||
			state.Current == nil || state.Pending != nil) || state.Database != blank.Database {
		return state, problem(Failed, "recovery.state.identity", nil)
	}
	if state.Current != nil && (!validGeneration(state.Current.Generation) || !validSystemIdentifier(state.Current.SystemIdentifier) || state.Current.Baseline != "" && !shaText(state.Current.Baseline) ||
		state.Current.AdoptedPosition != 0 && (state.Current.Baseline == "" || state.Current.AdoptedPosition < state.Current.Inherited)) ||
		state.Pending != nil && (state.Pending.Target.AdoptedPosition != 0 || !shaText(state.Pending.ID) || !validGeneration(state.Pending.Target.Generation) ||
			!validSystemIdentifier(state.Pending.Target.SystemIdentifier) || !shaText(state.Pending.Checkpoint) || state.Pending.Target.Baseline != "" && state.Pending.Target.Baseline != state.Pending.Checkpoint) {
		return state, problem(Failed, "recovery.state.generation", nil)
	}
	return state, nil
}

func (c *Controller) saveState(s durableState) error {
	raw, err := json.Marshal(s)
	if err != nil {
		return err
	}
	if err = atomicWrite(c.stateDir, "recovery.json", raw); err != nil {
		return problem(Failed, "recovery.state.persist", err)
	}
	return nil
}
