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
package dockerregistry

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"go.opentelemetry.io/otel"
)

// The driver factory can only be registered once per process.
var registerDriverOnce sync.Once

func TestBuild(t *testing.T) {
	require := require.New(t)

	d, cleanup := newTestDriver()
	defer cleanup()
	registerDriverOnce.Do(RegisterKrakenStorageDriver)

	// registry.NewRegistry initializes OpenTelemetry for the whole process.
	// Keep it from exporting spans, and from leaking into other tests.
	t.Setenv("OTEL_TRACES_EXPORTER", "none")
	tp := otel.GetTracerProvider()
	prop := otel.GetTextMapPropagator()
	eh := otel.GetErrorHandler()
	defer func() {
		otel.SetTracerProvider(tp)
		otel.SetTextMapPropagator(prop)
		otel.SetErrorHandler(eh)
	}()

	config := Config{}
	r, err := config.Build(config.ReadWriteParameters(d.transferer, d.cas, tally.NoopScope))
	require.NoError(err)
	require.NotNil(r)
}
