// Copyright (c) 2016-2019 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package tagclient

import (
	"crypto/tls"

	"github.com/uber/kraken/utils/httputil"
)

// Provider maps addresses into Clients.
type Provider interface {
	Provide(addr string) Client
}

type provider struct{ sendTLS httputil.SendOption }

// NewProvider creates a Provider which wraps NewSingleClient.
func NewProvider(config *tls.Config) Provider {
	return provider{httputil.NewSendTLSTransport(config)}
}

func (p provider) Provide(addr string) Client {
	return newSingleClient(addr, p.sendTLS)
}
