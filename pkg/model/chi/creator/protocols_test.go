// Copyright 2019 Altinity Ltd and/or its affiliates.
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

package creator_test

import (
	"encoding/xml"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"

	chi "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/altinity/clickhouse-operator/pkg/interfaces"
	"github.com/altinity/clickhouse-operator/pkg/model/chi/config"
	"github.com/altinity/clickhouse-operator/pkg/model/chi/namer"
)

func hostServicePorts(t *testing.T, cr *chi.ClickHouseInstallation, host *chi.Host) map[string]int32 {
	t.Helper()
	svc := buildCreator(cr).CreateService(interfaces.ServiceHost, host).First()
	require.NotNil(t, svc)
	ports := make(map[string]int32)
	for _, port := range svc.Spec.Ports {
		require.Equal(t, port.Port, port.TargetPort.IntVal)
		ports[port.Name] = port.Port
	}
	return ports
}

func TestComposableListeners(t *testing.T) {
	for _, tc := range []struct {
		name     string
		settings map[string]string
		tcp      int32
		tls      int32
		remove   bool
	}{
		{"proxy only", nil, chi.ChDefaultTCPPortNumber, 0, false},
		{"native on default port", map[string]string{
			"protocols/native/port": "9000",
		}, 9000, 0, true},
		{"legacy and native on same port", map[string]string{
			"protocols/native/port": "9000",
			"tcp_port":              "9000",
		}, 9000, 0, true},
		{"custom native", map[string]string{
			"protocols/native/port": "9007",
		}, 9007, 0, true},
		{"alias", map[string]string{
			"protocols/endpoint/impl": "native",
			"protocols/endpoint/port": "9008",
		}, 9008, 0, true},
		{"TLS alias", map[string]string{
			"protocols/encrypted/type": "tls",
			"protocols/encrypted/impl": "native",
			"protocols/endpoint/impl":  "encrypted",
			"protocols/endpoint/port":  "9448",
		}, chi.ChDefaultTCPPortNumber, 9448, false},
		{"conventional listener", map[string]string{
			"protocols/native/port": "9007",
			"protocols/tcp/type":    "tcp",
			"protocols/tcp/port":    "9009",
		}, 9009, 0, true},
		{"invalid conventional port", map[string]string{
			"protocols/native/port": "9007",
			"protocols/tcp/type":    "tcp",
			"protocols/tcp/port":    "65536",
		}, 9007, 0, true},
		{"invalid alias port", map[string]string{
			"protocols/native/port":   "9007",
			"protocols/endpoint/impl": "native",
			"protocols/endpoint/port": "invalid",
		}, 9007, 0, true},
		{"legacy", map[string]string{
			"protocols/native/port": "9007",
			"tcp_port":              "9012",
		}, 9012, 0, false},
		{"ambiguous", map[string]string{
			"protocols/native/port":   "9007",
			"protocols/endpoint/impl": "native",
			"protocols/endpoint/port": "9008",
		}, chi.ChDefaultTCPPortNumber, 0, false},
		{"ambiguous including default", map[string]string{
			"protocols/native/port":   "9000",
			"protocols/endpoint/impl": "native",
			"protocols/endpoint/port": "9001",
		}, chi.ChDefaultTCPPortNumber, 0, true},
		{"cycle", map[string]string{
			"protocols/a/impl": "b",
			"protocols/b/impl": "a",
			"protocols/a/port": "9008",
		}, chi.ChDefaultTCPPortNumber, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := newCluster(plainCluster, nil)
			cluster.Secure = types.NewStringBool(tc.tls != 0)
			cr := newCR(cluster)
			cr.Spec.Configuration.Settings = chi.NewSettingsScalarFromMap(map[string]string{
				"protocols/native/type": "tcp",
				"protocols/proxy/type":  "proxy1",
				"protocols/proxy/impl":  "native",
				"protocols/proxy/port":  "9100",
			}).SetScalarsFromMap(tc.settings)
			cr = normalize(t, cr)
			host := findHost(t, cr, plainCluster)
			require.Equal(t, tc.tcp, host.TCPPort.Value())
			require.Equal(t, tc.tls, host.TLSPort.Value())

			ports := hostServicePorts(t, cr, host)
			for _, port := range ports {
				require.NotEqual(t, int32(9100), port)
			}
			require.Equal(t, tc.tcp, ports[chi.ChDefaultTCPPortName])
			require.Equal(t, tc.tls, ports[chi.ChDefaultTLSPortName])

			g := config.NewGenerator(cr, namer.New(), &config.GeneratorOptions{Settings: cr.Spec.Configuration.Settings})
			var settings struct {
				Proxy []struct {
					Type string `xml:"type"`
					Impl string `xml:"impl"`
					Port int    `xml:"port"`
				} `xml:"protocols>proxy"`
			}
			require.NoError(t, xml.Unmarshal([]byte(g.GetGlobalSettings()), &settings))
			require.Len(t, settings.Proxy, 1)
			require.Equal(t, "proxy1", settings.Proxy[0].Type)
			require.Equal(t, "native", settings.Proxy[0].Impl)
			require.Equal(t, 9100, settings.Proxy[0].Port)
			files := config.NewFilesGeneratorDomain(g)
			generated := make(map[string]string)
			opts := config.NewFilesGeneratorOptions().SetHost(host)
			files.CreateConfigFilesGroupCommon(generated, opts)
			files.CreateConfigFilesGroupHost(generated, opts)
			replica := tc.tcp
			if tc.tls != 0 {
				replica = tc.tls
			}
			remote := generated["chop-generated-remote_servers.xml"]
			require.Contains(t, remote, fmt.Sprintf("<port>%d</port>", replica))
			require.NotContains(t, remote, "<port>9100</port>")
			bindings := generated["chop-generated-hostname-ports.xml"]
			require.NotEmpty(t, bindings)
			if tc.tls != 0 {
				require.Contains(t, bindings, `<tcp_port_secure remove="1"/>`)
			} else {
				require.Contains(t, bindings, "<tcp_port_secure>0</tcp_port_secure>")
			}
			if tc.remove {
				require.Contains(t, bindings, `<tcp_port remove="1"/>`)
			} else {
				require.NotContains(t, bindings, "<tcp_port ")
			}
			if legacy, ok := tc.settings["tcp_port"]; ok && !tc.remove {
				require.Contains(t, bindings, "<tcp_port>"+legacy+"</tcp_port>")
			} else {
				require.NotContains(t, bindings, "<tcp_port>")
			}
		})
	}
}

func TestHostRedefinesCommonListener(t *testing.T) {
	cluster := newCluster(plainCluster, nil)
	cluster.Settings = chi.NewSettingsScalarFromMap(map[string]string{
		"protocols/native/type": "proxy1",
		"protocols/native/impl": "base",
	})
	cr := newCR(cluster)
	cr.Spec.Configuration.Settings = chi.NewSettingsScalarFromMap(map[string]string{
		"protocols/base/type":   "tcp",
		"protocols/native/type": "tcp",
		"protocols/native/port": "9007",
	})
	cr = normalize(t, cr)
	host := findHost(t, cr, plainCluster)
	require.Equal(t, chi.ChDefaultTCPPortNumber, host.TCPPort.Value())
	require.Equal(t, chi.ChDefaultTCPPortNumber, hostServicePorts(t, cr, host)[chi.ChDefaultTCPPortName])

	g := config.NewGenerator(cr, namer.New(), &config.GeneratorOptions{Settings: cr.Spec.Configuration.Settings})
	files := config.NewFilesGeneratorDomain(g)
	generated := make(map[string]string)
	opts := config.NewFilesGeneratorOptions().SetHost(host)
	files.CreateConfigFilesGroupCommon(generated, opts)
	files.CreateConfigFilesGroupHost(generated, opts)
	require.Contains(t, generated["chop-generated-remote_servers.xml"], "<port>9000</port>")
	bindings := generated["chop-generated-hostname-ports.xml"]
	require.NotEmpty(t, bindings)
	require.NotContains(t, bindings, "<tcp_port>")
	require.NotContains(t, bindings, "<tcp_port ")
}

func TestHostComposableHTTPPorts(t *testing.T) {
	cluster := newCluster(plainCluster, nil)
	cluster.Settings = chi.NewSettingsScalarFromMap(map[string]string{
		"protocols/web/port": "8127",
	})
	cr := newCR(cluster)
	cr.Spec.Configuration.Settings = chi.NewSettingsScalarFromMap(map[string]string{
		"protocols/web/type":   "http",
		"protocols/http/type":  "http",
		"protocols/http/port":  "8126",
		"protocols/https/type": "tls",
		"protocols/https/impl": "http",
		"protocols/https/port": "8447",
	})
	cr = normalize(t, cr)
	host := findHost(t, cr, plainCluster)
	require.Equal(t, int32(8127), host.HTTPPort.Value())
	require.Equal(t, int32(8447), host.HTTPSPort.Value())

	ports := hostServicePorts(t, cr, host)
	require.Equal(t, int32(8127), ports[chi.ChDefaultHTTPPortName])
	require.Equal(t, int32(8447), ports[chi.ChDefaultHTTPSPortName])

	g := config.NewGenerator(cr, namer.New(), &config.GeneratorOptions{Settings: cr.Spec.Configuration.Settings})
	require.Contains(t, g.GetHostSettings(host), "<port>8127</port>")
	require.Contains(t, g.GetGlobalSettings(), "<port>8447</port>")
	files := make(map[string]string)
	config.NewFilesGeneratorDomain(g).CreateConfigFilesGroupHost(files, config.NewFilesGeneratorOptions().SetHost(host))
	bindings := files["chop-generated-hostname-ports.xml"]
	require.NotEmpty(t, bindings)
	require.Contains(t, bindings, `<http_port remove="1"/>`)
	require.Contains(t, bindings, `<https_port remove="1"/>`)
}

func TestProxyServiceTemplate(t *testing.T) {
	cluster := newCluster(plainCluster, nil)
	cluster.Templates = &chi.TemplatesList{ReplicaServiceTemplate: "proxy"}
	cr := newCR(cluster)
	cr.Spec.Templates.ServiceTemplates = []chi.ServiceTemplate{{
		Name: "proxy",
		Spec: core.ServiceSpec{Ports: []core.ServicePort{{Name: "proxy", Port: 9100}}},
	}}
	cr.Spec.Configuration.Settings = chi.NewSettingsScalarFromMap(map[string]string{
		"protocols/native/type": "tcp",
		"protocols/native/port": "9007",
		"protocols/proxy/type":  "proxy1",
		"protocols/proxy/impl":  "native",
		"protocols/proxy/port":  "9100",
	})
	cr = normalize(t, cr)
	host := findHost(t, cr, plainCluster)
	require.Equal(t, int32(9007), host.TCPPort.Value())
	svc := buildCreator(cr).CreateService(interfaces.ServiceHost, host).First()
	require.NotNil(t, svc)
	require.Equal(t, int32(9100), svc.Spec.Ports[0].Port)
}
