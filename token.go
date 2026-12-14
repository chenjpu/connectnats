// Copyright 2026 chenjpu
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

import "crypto/rand"

// randomToken returns a fresh identifier that a peer cannot predict from the
// identifiers it has already seen. crypto/rand.Text draws 128 bits from the
// system CSPRNG and encodes them as 26 base32 characters, every one of which is
// valid inside a single NATS subject token.
//
// The identifiers used to be nuid.Next() values: a per-process random prefix
// followed by a counter. Two identifiers from one process therefore shared
// their first twelve characters and differed only by a small, ordered delta, so
// a caller that observed one token — a StreamID in metrics, the request inbox a
// ready frame names, the pool prefix in a subject — could compute the next ones
// and publish into another call's inbox (ADR-036).
//
// randomToken panics if the system CSPRNG fails. Without unpredictable
// identifiers the inbox isolation this package promises is void, so a degraded
// fallback would silently reopen the hole; letting the panic escape is the
// honest outcome. The panic is deliberately not converted into a call error:
// randomToken also runs on NATS dispatch goroutines, and a failed CSPRNG is a
// process-level fault, not one call's failure.
func randomToken() string {
	return rand.Text()
}
