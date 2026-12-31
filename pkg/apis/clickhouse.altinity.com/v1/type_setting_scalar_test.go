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

package v1

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// A number in the CR reaches the ClickHouse config with the value the user wrote.
func TestSettingScalarFromJSON(t *testing.T) {
	for value, expected := range map[string]string{
		// Whole numbers are written as int
		"0":           "0",
		"10":          "10",
		"1.0":         "1",
		"-1":          "-1",
		"10000000000": "10000000000",
		// Long ints must not get an exponent (1e+10)
		"-10000000000": "-10000000000",
		"1e10":         "10000000000",
		// 2^53-1, the biggest range where float64 keeps every int exact
		"9007199254740991": "9007199254740991",
		// Longer ints are exact too
		"9007199254740993":     "9007199254740993",
		"-9223372036854775808": "-9223372036854775808",
		"18446744073709551615": "18446744073709551615",
		// Does not fit into any int
		"1e20": "100000000000000000000",
		// 6 decimals are exact
		"0.85":   "0.850000",
		"0.001":  "0.001000",
		"0.0005": "0.000500",
		"0.0001": "0.000100",
		"1.0005": "1.000500",
		"-0.5":   "-0.500000",
		// 6 decimals are not enough
		"1e-7":       "0.0000001",
		"0.12345678": "0.12345678",
		"0.9999999":  "0.9999999",
		// Not a number
		`"0.0001"`: "0.0001",
		"true":     "true",
	} {
		t.Run(value, func(t *testing.T) {
			settings := NewSettings()
			require.NoError(t, json.Unmarshal([]byte(`{"name":`+value+`}`), settings))
			require.Equal(t, expected, settings.Get("name").ScalarString())
		})
	}
}

// Items of an array go through the same conversion.
func TestSettingVectorFromJSON(t *testing.T) {
	settings := NewSettings()
	require.NoError(t, json.Unmarshal([]byte(`{"name":[0.0005,10000000000,18446744073709551615,"a"]}`), settings))
	require.Equal(t, []string{"0.000500", "10000000000", "18446744073709551615", "a"}, settings.Get("name").VectorOfStrings())
}

func TestSettingScalarFromFloat32(t *testing.T) {
	for value, expected := range map[float32]string{
		10:     "10",
		0.1:    "0.100000",
		0.0001: "0.000100",
		1e-7:   "0.0000001",
	} {
		require.Equal(t, expected, MustNewSettingScalarFromAny(value).ScalarString())
	}
}
