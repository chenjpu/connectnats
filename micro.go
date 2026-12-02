// Copyright 2026 The Connect Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package connectnats

import (
	"fmt"
	"maps"
	"sort"
	"strings"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go/micro"
)

// MicroConfig configures the NATS micro discovery adapter for one Mount.
//
// The adapter answers the read-only control verbs defined by nats.go/micro:
// $SRV.PING, $SRV.INFO, and $SRV.STATS, in the io.nats.micro.v1 response
// schema. Every service registered on the connect.Server passed to Mount is
// published; Services only overrides the identity of individual services.
//
// Discovery is metadata, not a data path. Enabling it adds one $SRV.>
// subscription per Mount, leaves the v1 wire protocol untouched, and does not
// take part in dispatch. A deployment that also runs nats.go/micro services
// must not reuse a service name: both implementations would answer the same
// control subjects.
type MicroConfig struct {
	// Version is the SemVer-compatible version reported for every service.
	// nats micro tooling expects SemVer, but the adapter only requires a
	// non-empty value. Mount returns CodeInvalidArgument when it is empty.
	Version string
	// Description is the human-readable description reported by $SRV.INFO.
	// Empty is allowed.
	Description string
	// Metadata annotates every service. The map is copied; nil is reported as
	// the empty object, matching nats.go/micro.
	Metadata map[string]string
	// Services overrides Version, Description, Metadata, and the published name
	// for individual services, keyed by the service token from the procedure. A
	// zero field inherits the value above; a non-nil Metadata map replaces the
	// global one. A key that does not name a registered service is rejected by
	// Mount.
	Services map[string]MicroServiceInfo
}

// MicroServiceInfo overrides the discovery identity of one service. Zero
// values inherit the corresponding MicroConfig field.
type MicroServiceInfo struct {
	// Name replaces the published service name. The default is the service
	// token from the procedure with every "." replaced by "-", so
	// "/acme.ping.v1.PingService/Ping" publishes as "acme-ping-v1-PingService"
	// and needs no configuration. That derived name is a single NATS token and
	// is usually what a monitor already shows for the equivalent nats.go/micro
	// service.
	//
	// Set Name only to shorten the label or to disambiguate a collision, since
	// control subjects are $SRV.<verb>.<name>: the published name must be a
	// single token (no ".", wildcard, or whitespace) and must be unique within
	// the Mount.
	Name string
	// Version overrides MicroConfig.Version when non-empty.
	Version string
	// Description overrides MicroConfig.Description when non-empty.
	Description string
	// Metadata replaces MicroConfig.Metadata when non-nil. An empty non-nil
	// map reports an empty object rather than the global metadata.
	Metadata map[string]string
}

// WithMicroDiscovery publishes every mounted service on the NATS micro
// control subjects $SRV.PING, $SRV.INFO, and $SRV.STATS.
//
// The adapter is disabled by default: when it is not enabled, Mount creates no
// $SRV subscription and no counters. Enabling it requires Version to be
// non-empty; Mount otherwise returns CodeInvalidArgument.
//
// Each service is published under its service token with "." replaced by "-",
// so a generated "/acme.ping.v1.PingService/Ping" becomes
// "acme-ping-v1-PingService". MicroServiceInfo.Name overrides the label, and
// Mount rejects two services that would publish under one name because
// $SRV.PING.<name> must have one answer.
//
// The adapter needs subscribe permission on "$SRV.>" to receive the control
// requests, plus publish permission for the reply subject it answers on: the
// monitor's inbox (usually "_INBOX.>") unless the user configures
// allow_responses. Answering is a plain msg.Respond publish, so subscribe
// permission alone leaves $SRV.PING unanswered. It is a server-side capability:
// a Transport ignores this option.
//
// Statistics follow the Metrics contract: one stream is one request, whether
// it is unary or streaming, and only server-side streams are counted. The
// reported processing time is StreamMetrics.Duration, which includes queueing
// and transport time rather than handler CPU time alone. num_errors counts ends
// whose code is not Canceled, DeadlineExceeded, Unavailable, or DataLoss;
// Internal is counted as a business error because the transport cannot tell a
// handler-authored Internal from a local protocol violation. See
// docs/micro-adapter.md for the full mapping.
func WithMicroDiscovery(config MicroConfig) Option {
	return optionFunc(func(settings *options) {
		resolved := &microConfig{
			version:     config.Version,
			description: config.Description,
			metadata:    maps.Clone(config.Metadata),
			services:    make(map[string]MicroServiceInfo, len(config.Services)),
		}
		for name, service := range config.Services {
			service.Metadata = maps.Clone(service.Metadata)
			resolved.services[name] = service
		}
		settings.micro = resolved
	})
}

// microConfig is the resolved, immutable form of MicroConfig. The maps are
// copied when the option is applied, so later mutation of the caller's values
// does not change what Mount publishes.
type microConfig struct {
	version     string
	description string
	metadata    map[string]string
	services    map[string]MicroServiceInfo
}

// microPlan is the discovery table built once by Mount. Read-only callbacks
// share it, so nothing in it is mutated after construction.
type microPlan struct {
	services []*microService
	byName   map[string]*microService
}

// microService is one connect service as a $SRV monitor sees it.
type microService struct {
	// token is the connect service token from the procedure. It keys the
	// override table and appears only in error messages.
	token       string
	name        string
	version     string
	description string
	metadata    map[string]string
	endpoints   []microEndpoint
}

// microEndpoint pairs the data-plane procedure with its discovery identity.
// procedure is the Metrics key; info is what INFO and STATS publish.
type microEndpoint struct {
	procedure string
	info      micro.EndpointInfo
}

// newMicroPlan validates the discovery configuration against the registered
// services and builds the immutable plan. It runs before Mount creates any
// subscription, so a rejected configuration leaves nothing to roll back.
func newMicroPlan(opts *options, byService map[string][]connect.Spec) (*microPlan, error) {
	config := opts.micro
	if config.version == "" {
		return nil, errorf(connect.CodeInvalidArgument, "connectnats: micro discovery requires a version")
	}
	for name := range config.services {
		if _, ok := byService[name]; !ok {
			return nil, errorf(
				connect.CodeInvalidArgument,
				"connectnats: micro discovery configures unknown service %q",
				name,
			)
		}
	}
	names := make([]string, 0, len(byService))
	for name := range byService {
		names = append(names, name)
	}
	sort.Strings(names)
	plan := &microPlan{byName: make(map[string]*microService, len(names))}
	for _, name := range names {
		service, err := newMicroService(opts, name, byService[name], config.services[name])
		if err != nil {
			return nil, err
		}
		// Two services under one published name would make $SRV.PING.<name>
		// return two answers for a name the monitor treats as one service. This
		// is reachable even without overrides, because "a.b.Svc" and "a-b.Svc"
		// both derive "a-b-Svc".
		if existing, ok := plan.byName[service.name]; ok {
			return nil, errorf(
				connect.CodeInvalidArgument,
				"connectnats: micro discovery publishes %q for both %q and %q; set MicroServiceInfo.Name to tell them apart",
				service.name,
				existing.token,
				service.token,
			)
		}
		plan.services = append(plan.services, service)
		plan.byName[service.name] = service
	}
	return plan, nil
}

// newMicroService resolves one service identity and its endpoint list. The
// published name defaults to the dash-joined service token and can be
// overridden. The endpoint subjects and queue group come from the same helpers
// the data plane uses, so INFO cannot drift from the actual routing.
func newMicroService(opts *options, name string, specs []connect.Spec, override MicroServiceInfo) (*microService, error) {
	service := &microService{
		token:       name,
		name:        microServiceName(name),
		version:     opts.micro.version,
		description: opts.micro.description,
		metadata:    opts.micro.metadata,
	}
	if override.Name != "" {
		service.name = override.Name
	}
	if err := validateMicroServiceName(service.name); err != nil {
		return nil, err
	}
	if override.Version != "" {
		service.version = override.Version
	}
	if override.Description != "" {
		service.description = override.Description
	}
	if override.Metadata != nil {
		service.metadata = override.Metadata
	}
	for _, spec := range specs {
		subject, err := subjectForProcedure(opts.subjectPrefix, spec.Procedure)
		if err != nil {
			return nil, fmt.Errorf("connectnats: micro discovery for %q: %w", spec.Procedure, err)
		}
		_, method, err := splitProcedure(spec.Procedure)
		if err != nil {
			return nil, fmt.Errorf("connectnats: micro discovery for %q: %w", spec.Procedure, err)
		}
		service.endpoints = append(service.endpoints, microEndpoint{
			procedure: spec.Procedure,
			info: micro.EndpointInfo{
				Name:       method,
				Subject:    subject,
				QueueGroup: queueGroupFor(opts.queueGroup, name),
			},
		})
	}
	sort.Slice(service.endpoints, func(i, j int) bool {
		return service.endpoints[i].info.Name < service.endpoints[j].info.Name
	})
	return service, nil
}

// microServiceName derives the published name from a service token. A
// protobuf service token is "package.Service", so replacing "." with "-"
// yields one NATS token that keeps the package path visible: "common.v1" plus
// "AttachmentService" publishes as "common-v1-AttachmentService".
func microServiceName(token string) string {
	return strings.ReplaceAll(token, ".", "-")
}

// validateMicroServiceName enforces the one-token rule for the *published*
// name that makes $SRV.<verb>.<name> unambiguous. Service tokens may contain
// dots; the derived or overridden name may not.
func validateMicroServiceName(name string) error {
	if name == "" || strings.ContainsAny(name, ". \t\r\n*>") {
		return errorf(
			connect.CodeInvalidArgument,
			"connectnats: micro discovery published name must be a single NATS token, got %q",
			name,
		)
	}
	return nil
}

// identity returns the fields shared by PING, INFO, and STATS. nats.go/micro
// normalizes a nil service metadata map to {}, and monitors compare that shape,
// so the adapter does the same instead of emitting null.
func (s *microService) identity(instanceID string) micro.ServiceIdentity {
	metadata := maps.Clone(s.metadata)
	if metadata == nil {
		metadata = map[string]string{}
	}
	return micro.ServiceIdentity{
		Name:     s.name,
		ID:       instanceID,
		Version:  s.version,
		Metadata: metadata,
	}
}
