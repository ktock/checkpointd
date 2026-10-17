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

// Package utils holds checkpointd's shared general helpers, such as its logger and its retry backoff, which never decide anything of checkpointd's own.
package utils

import "github.com/sirupsen/logrus"

// logger is the one logger of the command, which the server configures at startup.
var logger = logrus.New()

// Debugf logs a debug message.
func Debugf(format string, args ...any) { logger.Debugf(format, args...) }

// Infof logs an info message.
func Infof(format string, args ...any) { logger.Infof(format, args...) }

// Fatalf logs a fatal message and exits the process.
func Fatalf(format string, args ...any) { logger.Fatalf(format, args...) }

// SetFormatter sets the format of every message.
func SetFormatter(f logrus.Formatter) { logger.SetFormatter(f) }

// SetLevel sets the least severe level that is logged.
func SetLevel(level logrus.Level) { logger.SetLevel(level) }
