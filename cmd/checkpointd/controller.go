// Copyright 2026 Google LLC
// Copyright 2026 checkpointd authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/ktock/checkpointd/cmd/checkpointd/utils"
	config "github.com/ktock/checkpointd/internal/config/checkpointd"
	"github.com/ktock/checkpointd/internal/controller"
	"github.com/ktock/checkpointd/internal/controller/eventlog"
	"github.com/ktock/checkpointd/internal/harness/substrate"
	"github.com/sirupsen/logrus"
)

// slogLevel backs the slog handler below and is updated by --log-level once
// flags are parsed, after this file's own init() has already run.
var slogLevel = new(slog.LevelVar)

func init() {
	utils.SetFormatter(&logrus.JSONFormatter{})
	// Some internal packages log via slog instead of this file's own logrus logger, so slog's default handler needs to be JSON too.
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{
		Level: slogLevel,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if a.Key == slog.LevelKey {
				a.Value = slog.StringValue(strings.ToLower(a.Value.String()))
			}
			return a
		},
	})))
}

// setLogLevel applies level to both this process's loggers: this file's own
// logrus logger, and the slog default used by internal packages.
func setLogLevel(level logrus.Level) {
	utils.SetLevel(level)
	switch {
	case level >= logrus.DebugLevel:
		slogLevel.Set(slog.LevelDebug)
	case level == logrus.InfoLevel:
		slogLevel.Set(slog.LevelInfo)
	case level == logrus.WarnLevel:
		slogLevel.Set(slog.LevelWarn)
	default:
		slogLevel.Set(slog.LevelError)
	}
}

// newController builds the controller of cfg's harnesses, and returns it with its event log and ctrlOpts, which then carry the incarnation registry every substrate harness checks its actors' processes with.
func newController(ctx context.Context, cfg *config.Config, ctrlOpts substrate.ControlAPIOptions) (*controller.Controller, eventlog.EventLog, substrate.ControlAPIOptions, error) {
	el, err := buildEventLog(cfg)
	if err != nil {
		return nil, nil, ctrlOpts, fmt.Errorf("building event log: %w", err)
	}
	db, _, ok := eventlog.SQLDB(el)
	if !ok {
		return nil, nil, ctrlOpts, fmt.Errorf("checkpointd requires a SQL-backed event log (sqlite or postgres), not %T", el)
	}
	if ctrlOpts.Incarnations, err = substrate.NewSQLIncarnations(ctx, db); err != nil {
		return nil, nil, ctrlOpts, err
	}
	reg := controller.NewRegistry()
	var defaultHarnessID string
	for _, sc := range cfg.Registry.Substrate {
		h, err := sc.NewHarness(sc.Endpoint, ctrlOpts)
		if err != nil {
			return nil, nil, ctrlOpts, fmt.Errorf("substrate harness %q: %w", sc.ID, err)
		}
		if err := reg.RegisterHarness(sc.ID, h); err != nil {
			return nil, nil, ctrlOpts, fmt.Errorf("register substrate harness %q: %w", sc.ID, err)
		}
		if sc.Default {
			defaultHarnessID = sc.ID
		}
	}
	if defaultHarnessID != "" {
		if err := reg.SetDefaultHarness(defaultHarnessID); err != nil {
			return nil, nil, ctrlOpts, fmt.Errorf("set default harness %q: %w", defaultHarnessID, err)
		}
	}

	c, err := controller.New(ctx, controller.Config{
		Registry:        reg,
		EventLogBuilder: func() (eventlog.EventLog, error) { return el, nil },
	})
	if err != nil {
		return nil, nil, ctrlOpts, err
	}
	return c, el, ctrlOpts, nil
}

// buildEventLog constructs cfg.EventLog's configured backend.
func buildEventLog(cfg *config.Config) (eventlog.EventLog, error) {
	if cfg.EventLog.PostgresConfig.DSN != "" {
		dsn := os.ExpandEnv(cfg.EventLog.PostgresConfig.DSN)
		if dsn == "" {
			return nil, fmt.Errorf("eventlog: postgres dsn %q expanded to empty", cfg.EventLog.PostgresConfig.DSN)
		}
		return eventlog.OpenPostgresEventLog(dsn)
	}
	return eventlog.OpenSQLiteEventLog(cfg.EventLog.SQLiteConfig.Filename)
}
