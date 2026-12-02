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
	"encoding/json"
	"strings"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/micro"
)

const (
	// microControlPrefix roots every NATS micro control subject.
	microControlPrefix = "$SRV"

	microPingVerb = "PING"
	microInfoVerb = "INFO"
)

// microServer answers discovery requests for one Mount. Every instance owns a
// single $SRV.> subscription and dispatches by token, so the footprint is one
// subscription regardless of how many services the Mount publishes (ADR-028).
type microServer struct {
	opts       *options
	instanceID string
	plan       *microPlan
}

// dispatch is the NATS callback for the $SRV.> subscription.
//
// Control traffic is best-effort. A request without a reply inbox, an unknown
// verb, a name or id that does not belong to this Mount, or an unexpected
// token count is dropped without a response: "$SRV.>" already matched the
// message, so the requester sees its own timeout instead of NATS's
// no-responders status. Answering "not found" would let one instance speak for
// another implementation that owns the same name.
func (m *microServer) dispatch(msg *nats.Msg) {
	if msg.Reply == "" {
		return
	}
	tokens := strings.Split(msg.Subject, ".")
	if len(tokens) < 2 || len(tokens) > 4 || tokens[0] != microControlPrefix {
		return
	}
	var encode func(*microService) ([]byte, error)
	switch tokens[1] {
	case microPingVerb:
		encode = func(service *microService) ([]byte, error) {
			return json.Marshal(micro.Ping{
				ServiceIdentity: service.identity(m.instanceID),
				Type:            micro.PingResponseType,
			})
		}
	case microInfoVerb:
		encode = func(service *microService) ([]byte, error) {
			endpoints := make([]micro.EndpointInfo, 0, len(service.endpoints))
			for _, endpoint := range service.endpoints {
				endpoints = append(endpoints, endpoint.info)
			}
			return json.Marshal(micro.Info{
				ServiceIdentity: service.identity(m.instanceID),
				Type:            micro.InfoResponseType,
				Description:     service.description,
				Endpoints:       endpoints,
			})
		}
	default:
		return
	}
	for _, service := range m.targets(tokens) {
		payload, err := encode(service)
		if err != nil {
			m.opts.logMicroError(msg.Subject, err)
			return
		}
		if err := msg.Respond(payload); err != nil {
			m.opts.logMicroError(msg.Subject, err)
			return
		}
	}
}

// targets resolves the service addressed by a control subject. A global verb
// addresses every service in the Mount, a name addresses one, and name plus id
// addresses this instance only. The identity check uses the same token that
// roots the request-inbox pool, so a monitor cannot ask one instance to report
// another instance's id.
func (m *microServer) targets(tokens []string) []*microService {
	switch len(tokens) {
	case 2:
		return m.plan.services
	case 3:
		if service, ok := m.plan.byName[tokens[2]]; ok {
			return []*microService{service}
		}
	case 4:
		if service, ok := m.plan.byName[tokens[2]]; ok && tokens[3] == m.instanceID {
			return []*microService{service}
		}
	}
	return nil
}
