// Copyright 2026 Google LLC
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

// Package ate provides a client for the Agent Substrate Control API.
package ate

import (
	"context"
	"fmt"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// DefaultTarget is the in-cluster Control API address used when no target is given.
const DefaultTarget = "api.ate-system.svc:443"

type Client struct {
	namespace string
	template  string
	conn      *grpc.ClientConn
}

// NewClient creates a new actor client.
func NewClient(ns, template, target string, opts ...grpc.DialOption) (*Client, error) {
	if ns == "" {
		return nil, fmt.Errorf("namespace cannot be empty")
	}
	if template == "" {
		return nil, fmt.Errorf("template cannot be empty")
	}
	if target == "" {
		target = DefaultTarget
	}
	if len(opts) == 0 {
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	conn, err := grpc.NewClient(target, opts...)
	if err != nil {
		return nil, fmt.Errorf("error when creating Control client: %w", err)
	}
	return &Client{
		namespace: ns,
		template:  template,
		conn:      conn,
	}, nil
}

// Template returns the ActorTemplate this client creates actors from.
func (c *Client) Template() *ateapipb.ObjectRef {
	return &ateapipb.ObjectRef{Atespace: c.namespace, Name: c.template}
}

// CreateActor creates a new actor.
func (c *Client) CreateActor(ctx context.Context, id string) (*ateapipb.Actor, error) {
	client := ateapipb.NewControlClient(c.conn)
	// TODO(wjjclaud): Configure atespace in manifests instead of reusing the namespace.
	if _, err := client.CreateAtespace(ctx, &ateapipb.CreateAtespaceRequest{
		Atespace: &ateapipb.Atespace{Metadata: &ateapipb.ResourceMetadata{Name: c.namespace}},
	}); err != nil && status.Code(err) != codes.AlreadyExists {
		return nil, fmt.Errorf("error when calling Control.CreateAtespace: %w", err)
	}
	actor, err := client.CreateActor(ctx, &ateapipb.CreateActorRequest{
		Actor: &ateapipb.Actor{
			Metadata:      &ateapipb.ResourceMetadata{Atespace: c.namespace, Name: id},
			ActorTemplate: &ateapipb.ObjectRef{Atespace: c.namespace, Name: c.template},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("error when calling Control.CreateActor: %w", err)
	}
	return actor, nil
}

// GetActor retrieves the current state of the actor backing conversationID.
func (c *Client) GetActor(ctx context.Context, id string) (*ateapipb.Actor, error) {
	client := ateapipb.NewControlClient(c.conn)
	actor, err := client.GetActor(ctx, &ateapipb.GetActorRequest{
		Actor: &ateapipb.ObjectRef{Atespace: c.namespace, Name: id},
	})
	if err != nil {
		return nil, fmt.Errorf("error when calling Control.GetActor: %w", err)
	}
	return actor, nil
}

// RevertActor discards the actor's current execution and returns it to SUSPENDED
// at its last completed snapshot, which is how a CRASHED actor is recovered.
func (c *Client) RevertActor(ctx context.Context, id string) (*ateapipb.Actor, error) {
	client := ateapipb.NewControlClient(c.conn)
	resp, err := client.RevertActor(ctx, &ateapipb.RevertActorRequest{
		Actor: &ateapipb.ObjectRef{Atespace: c.namespace, Name: id},
	})
	if err != nil {
		return nil, fmt.Errorf("error when calling Control.RevertActor: %w", err)
	}
	return resp.GetActor(), nil
}

// ResumeActor resumes the actor, scheduling it onto a worker. The returned
// actor carries the worker IP once it is running.
func (c *Client) ResumeActor(ctx context.Context, id string) (*ateapipb.ResumeActorResponse, error) {
	client := ateapipb.NewControlClient(c.conn)
	resp, err := client.ResumeActor(ctx, &ateapipb.ResumeActorRequest{
		Actor: &ateapipb.ObjectRef{Atespace: c.namespace, Name: id},
	})
	if err != nil {
		return nil, fmt.Errorf("error when calling Control.ResumeActor: %w", err)
	}
	return resp, nil
}

// DeleteActor deletes the actor in any state, treating NotFound as success.
func (c *Client) DeleteActor(ctx context.Context, id string) error {
	client := ateapipb.NewControlClient(c.conn)
	_, err := client.DeleteActor(ctx, &ateapipb.DeleteActorRequest{
		Actor: &ateapipb.ObjectRef{Atespace: c.namespace, Name: id},
	})
	if err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("error when calling Control.DeleteActor: %w", err)
	}
	return nil
}

// DeleteActorUID deletes the actor backing id only while it is the actor with uid, so a stale read never deletes an actor created since.
func (c *Client) DeleteActorUID(ctx context.Context, id, uid string) error {
	client := ateapipb.NewControlClient(c.conn)
	_, err := client.DeleteActor(ctx, &ateapipb.DeleteActorRequest{
		Actor:   &ateapipb.ObjectRef{Atespace: c.namespace, Name: id},
		Options: &ateapipb.DeleteOptions{Uid: uid},
	})
	if err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("error when calling Control.DeleteActor for uid %s: %w", uid, err)
	}
	return nil
}

// SuspendActor suspends the actor and returns once its snapshot is durable.
// An asynchronous suspend would leave a committed snapshot on one node until its upload ends, so a node lost then would lose it.
func (c *Client) SuspendActor(ctx context.Context, id string) (*ateapipb.SuspendActorResponse, error) {
	client := ateapipb.NewControlClient(c.conn)
	resp, err := client.SuspendActor(ctx, &ateapipb.SuspendActorRequest{
		Actor:   &ateapipb.ObjectRef{Atespace: c.namespace, Name: id},
		Options: &ateapipb.SuspendOptions{Mode: ateapipb.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS},
	})
	if err != nil {
		return nil, fmt.Errorf("error when calling Control.SuspendActor: %w", err)
	}
	return resp, nil
}

// Close closes the gRPC connection.
func (c *Client) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}
