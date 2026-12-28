package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"mmdb/protocol"
	"mmdb/src/gcs"
	"mmdb/src/integration"
)

func clusterCommand(args []string) error {
	if len(args) < 2 {
		return errors.New("ожидаются операция и путь config.json")
	}
	if args[0] == "service-run" && args[1] == "/etc/mmdb/config.json" {
		if _, err := os.Stat("/etc/mmdb/mmdb.conf"); err == nil {
			_ = os.Setenv("MMDB_SERVICE_MANAGED", "1")
			ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer cancel()
			return integration.ServeInitializedNode(ctx, "/etc/mmdb/mmdb.conf")
		}
	}
	if args[0] == "service-run" {
		if err := os.Setenv("MMDB_SERVICE_MANAGED", "1"); err != nil {
			return err
		}
		args[0] = "run"
	}
	c, err := integration.ReadConfig(args[1])
	if err != nil {
		if args[0] == "health" || args[0] == "readiness" {
			_ = json.NewEncoder(os.Stdout).Encode(integration.HealthReport{Version: 1, Check: args[0], Reason: "invalid_configuration"})
			os.Exit(1)
		}
		if args[0] == "run" && os.Getenv("MMDB_SERVICE_MANAGED") == "1" {
			return &integration.StartupError{Cause: err}
		}
		return err
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	action := args[0]
	switch action {
	case "init-check":
		server, extension, err := integration.CheckBootstrapArtifact(c)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(map[string]string{"server": server, "extension": extension})
	case "installation-check":
		return integration.CheckBootstrapInstallation(c)
	case "health", "readiness":
		if len(args) != 2 {
			return errors.New("лишние аргументы")
		}
		if code := integration.CheckServiceHealth(ctx, c, action, os.Stdout); code != 0 {
			os.Exit(code)
		}
		return nil
	case "upgrade-artifact-check":
		if len(args) != 2 {
			return errors.New("лишние аргументы")
		}
		return integration.ProbeUpgradeInstallation(ctx, c)
	case "upgrade-offline-window":
		if len(args) != 2 {
			return errors.New("ожидается exact window evidence в stdin")
		}
		var window struct {
			Lease   gcs.MaintenanceLease
			Release uint64
		}
		if err := json.NewDecoder(os.Stdin).Decode(&window); err != nil {
			return err
		}
		return integration.CheckOfflineWindow(c, window.Lease, window.Release)
	case "upgrade-offline", "upgrade-offline-check":
		if len(args) != 7 {
			return errors.New("ожидаются новый config и четыре SHA-256 прежнего и нового артефактов")
		}
		next, err := integration.ReadConfig(args[2])
		if err != nil {
			return err
		}
		hashes := [4]string{args[3], args[4], args[5], args[6]}
		if action == "upgrade-offline-check" {
			return integration.CheckOfflineUpgrade(ctx, c, next, hashes)
		}
		return integration.UpgradeOffline(ctx, c, next, hashes)
	case "validate", "bootstrap", "run", "status", "capabilities", "stop", "replacement-status", "retention-status":
		if len(args) != 2 {
			return errors.New("лишние аргументы")
		}
		switch action {
		case "validate":
			fmt.Println("Конфигурация кластера корректна")
			return nil
		case "bootstrap":
			return integration.Bootstrap(ctx, c)
		case "run":
			return integration.Run(ctx, c)
		default:
			return integration.Admin(ctx, c, integration.Request{Action: action}, os.Stdout)
		}
	case "retention-start", "retention-prune":
		if len(args) != 5 {
			return errors.New("ожидаются checkpoint, operation ID и epoch")
		}
		epoch, err := strconv.ParseUint(args[4], 10, 64)
		if err != nil {
			return err
		}
		return integration.Admin(ctx, c, integration.Request{Action: action, Checkpoint: args[2], Operation: args[3], Epoch: protocol.MembershipEpoch(epoch)}, os.Stdout)
	case "checkpoint-history":
		if len(args) != 3 {
			return errors.New("ожидается checkpoint ID")
		}
		return integration.Admin(ctx, c, integration.Request{Action: action, Checkpoint: args[2]}, os.Stdout)
	case "outcome":
		return lookupOutcome(ctx, c, args[2:], os.Stdout)
	case "transaction":
		if len(args) != 3 {
			return errors.New("ожидается global transaction ID")
		}
		return integration.Admin(ctx, c, integration.Request{Action: action, Transaction: protocol.TransactionID(args[2])}, os.Stdout)
	case "recovery-limit-delivery":
		if len(args) != 5 {
			return errors.New("ожидаются receiver ID, последняя недоступная позиция и operation ID")
		}
		id, err := strconv.ParseUint(args[2], 10, 64)
		if err != nil {
			return err
		}
		through, err := strconv.ParseUint(args[3], 10, 64)
		if err != nil {
			return err
		}
		return integration.Admin(ctx, c, integration.Request{Action: action, Member: protocol.MemberID(id), Through: through, Operation: args[4]}, os.Stdout)
	case "replacement-allocate":
		if len(args) != 7 {
			return errors.New("ожидаются старый ID, operation ID, endpoint, SHA-256 сертификата и allocation high-water mark")
		}
		old, err := strconv.ParseUint(args[2], 10, 64)
		if err != nil {
			return err
		}
		after, err := strconv.ParseUint(args[6], 10, 64)
		if err != nil {
			return err
		}
		return integration.Admin(ctx, c, integration.Request{Action: "replacement-start", Member: protocol.MemberID(old),
			Operation: args[3], Allocation: gcs.MemberBinding{Endpoint: args[4], Certificate: args[5]},
			AllocationAfter: protocol.MemberID(after)}, os.Stdout)
	case "replacement-start":
		if len(args) != 5 {
			return errors.New("ожидаются старый member ID, новый member ID и operation ID")
		}
		old, err := strconv.ParseUint(args[2], 10, 64)
		if err != nil {
			return err
		}
		next, err := strconv.ParseUint(args[3], 10, 64)
		if err != nil {
			return err
		}
		return integration.Admin(ctx, c, integration.Request{Action: action, Member: protocol.MemberID(old),
			NewMember: protocol.MemberID(next), Operation: args[4]}, os.Stdout)
	case "archive-anchor", "archive-delta-stage", "archive-delta-ack", "archive-fetch", "archive-stage", "archive-retire", "up", "down", "postgres-start", "postgres-stop", "gcs-restart", "compact", "compact-state", "checkpoint", "checkpoint-v2", "checkpoint-v3", "checkpoint-copy-v2", "checkpoint-baseline-v2", "retention-baseline", "restore", "rows", "sst", "sst-v2", "recovery-status", "recovery-check", "recovery-repair", "stop-status", "can-stop", "drain", "stop-check", "stop-cancel", "stop-execute", "maintenance", "sst-cancel", "replacement-assess":
		n := 3
		switch action {
		case "checkpoint-v2", "checkpoint-v3":
			if len(args) == 4 {
				n = 4
			}
		case "restore", "checkpoint-copy-v2", "checkpoint-baseline-v2", "retention-baseline", "stop-status", "drain", "stop-check", "stop-cancel", "stop-execute", "sst-cancel":
			n = 4
		case "sst":
			n = 5
		case "sst-v2":
			n = 6
		}
		if len(args) != n {
			return errors.New("ожидается member ID, для restore также checkpoint")
		}
		id, err := strconv.ParseUint(args[2], 10, 64)
		if err != nil {
			return err
		}
		op := integration.Request{Action: action, Member: protocol.MemberID(id)}
		if action == "restore" || action == "checkpoint-copy-v2" || action == "checkpoint-baseline-v2" || action == "retention-baseline" || (action == "checkpoint-v2" || action == "checkpoint-v3") && n == 4 {
			op.Checkpoint = args[3]
		} else if n == 4 {
			op.Operation = args[3]
		}
		if action == "sst" || action == "sst-v2" {
			donor, err := strconv.ParseUint(args[3], 10, 64)
			if err != nil {
				return err
			}
			op.Donor = protocol.MemberID(donor)
			op.Operation = args[4]
			if action == "sst-v2" {
				op.Checkpoint = args[5]
			}
		}
		return integration.Admin(ctx, c, op, os.Stdout)
	default:
		return fmt.Errorf("неизвестная операция %q", action)
	}
}
