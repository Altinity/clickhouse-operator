// Copyright 2019 Altinity Ltd and/or its affiliates. All rights reserved.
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
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strconv"

	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
)

// NewSettingScalar makes new scalar Setting
func NewSettingScalar(scalar string) *Setting {
	return &Setting{
		_type:  SettingTypeScalar,
		scalar: scalar,
	}
}

// NewSettingScalarFromAny makes new scalar Setting from untyped
func NewSettingScalarFromAny(untyped any) (*Setting, bool) {
	if scalar, ok := parseSettingScalarValue(untyped); ok {
		return NewSettingScalar(scalar), true
	}

	return nil, false
}

// MustNewSettingScalarFromAny makes new scalar Setting from untyped
func MustNewSettingScalarFromAny(untyped any) *Setting {
	if scalar, ok := parseSettingScalarValue(untyped); ok {
		return NewSettingScalar(scalar)
	}

	return nil
}

// formatFloat formats a float value without losing its fractional part.
// encoding/json decodes every number into float64 by default, long ints included, and "%v" prints a big float64
// with an exponent: 10000000000 becomes 1e+10. So a whole number has to be written as int explicitly.
// Only a whole number: a small fraction (0.0005) is a legitimate value of a setting and must not be cut off.
func formatFloat(value float64, bitSize int) string {
	if math.Trunc(value) == value {
		if math.Abs(value) < 1<<63 {
			// Consider it int
			return strconv.FormatInt(int64(value), 10)
		}
		// Does not fit into int64, the result of the cast would be undefined
		return strconv.FormatFloat(value, 'f', -1, bitSize)
	}
	// Prefer 6 decimals while they are exact, so a value written correctly before (0.850000) stays the same
	// and does not look like a config change
	formatted := fmt.Sprintf("%f", value)
	if parsed, err := strconv.ParseFloat(formatted, bitSize); (err == nil) && (parsed == value) {
		return formatted
	}
	return strconv.FormatFloat(value, 'f', -1, bitSize)
}

// unmarshalUseNumber is json.Unmarshal which keeps numbers as json.Number instead of float64
func unmarshalUseNumber(data []byte, v any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	return decoder.Decode(v)
}

// formatNumber keeps an integer exactly as it is written in the CR, and formats anything else as float
func formatNumber(number json.Number) (string, bool) {
	if value, err := number.Int64(); err == nil {
		return strconv.FormatInt(value, 10), true
	}
	if value, err := strconv.ParseUint(number.String(), 10, 64); err == nil {
		return strconv.FormatUint(value, 10), true
	}
	value, err := number.Float64()
	if err != nil {
		return "", false
	}
	return formatFloat(value, 64), true
}

func parseSettingScalarValue(untyped any) (string, bool) {
	typeOf := reflect.TypeOf(untyped)
	if typeOf == nil {
		// Unable to determine type of the value
		return "", false
	}

	switch untyped.(type) {
	case json.Number:
		// Has to be before fmt.Stringer, which json.Number implements
		return formatNumber(untyped.(json.Number))
	case fmt.Stringer:
		stringer := untyped.(fmt.Stringer)
		return fmt.Sprintf("%s", stringer), true
	case // scalar
		int, uint,
		int8, uint8,
		int16, uint16,
		int32, uint32,
		int64, uint64,
		bool,
		string:
		return fmt.Sprintf("%v", untyped), true
	case // scalar
		float32:
		return formatFloat(float64(untyped.(float32)), 32), true
	case // scalar
		float64:
		return formatFloat(untyped.(float64), 64), true
	}

	return "", false
}

// IsScalar checks whether setting is a scalar value
func (s *Setting) IsScalar() bool {
	return s.Type() == SettingTypeScalar
}

// ScalarString gets string scalar value of a setting
func (s *Setting) ScalarString() string {
	if s == nil {
		return ""
	}
	return s.scalar
}

// ScalarInt gets int scalar value of a setting
func (s *Setting) ScalarInt() int {
	if s == nil {
		return 0
	}
	if value, err := strconv.Atoi(s.scalar); err == nil {
		return value
	}

	return 0
}

// ScalarInt gets int scalar value of a setting
func (s *Setting) ScalarInt32Ptr() *types.Int32 {
	if s == nil {
		return nil
	}
	if value, err := strconv.Atoi(s.scalar); err == nil {
		return types.NewInt32(int32(value))
	}

	return nil
}

// scalarAsAny gets scalar value of a setting as any
func (s *Setting) scalarAsAny() any {
	if s == nil {
		return nil
	}

	return s.scalar
}
