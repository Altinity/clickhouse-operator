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
	"regexp"
	"sort"
	"strings"

	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/altinity/clickhouse-operator/pkg/util"
	"github.com/altinity/clickhouse-operator/pkg/xml"
	"gopkg.in/d4l3k/messagediff.v1"
)

// Specify returned errors for being re-used
var (
	errorNoSectionSpecified = fmt.Errorf("no section specified")
	errorNoPrefixSpecified  = fmt.Errorf("no prefix specified")
	errorNoSuffixSpecified  = fmt.Errorf("no suffix specified")
)

// SettingsName2KeyConverter is an interface to describe different converters.
// Implements 'Strategy' pattern.
type SettingsName2KeyConverter interface {
	// Name2Key converts name to storage key. This is the opposite to Key2Name
	Name2Key(name string) string
	// Key2Name converts storage key to name. This is the opposite to Name2Key
	Key2Name(key string) string
	// DeepCopySettingsName2KeyConverter is required for code auto-generator
	DeepCopySettingsName2KeyConverter() SettingsName2KeyConverter
}

// Settings specifies settings
type Settings struct {
	// data is a data storage
	data map[string]*Setting
	// converter is an interface to describe different converters.
	// Implements 'Strategy' pattern.
	converter SettingsName2KeyConverter `json:"-" yaml:"-" testdiff:"ignore"`
}

var (
	// unimplemented
	//_ yaml.Marshaler   = &Settings{}
	//_ yaml.Unmarshaler = &Settings{}
	_ json.Marshaler   = &Settings{}
	_ json.Unmarshaler = &Settings{}
)

// NewSettings creates new settings
func NewSettings() *Settings {
	s := &Settings{}
	s.ensureDataStorage()
	return s
}

func NewSettingsScalarFromMap(m map[string]string) *Settings {
	return NewSettings().SetScalarsFromMap(m)
}

// ensureDataStorage ensures all internals of the structure are in place
func (s *Settings) ensureDataStorage() {
	if s == nil {
		return
	}
	if s.data == nil {
		s.data = make(map[string]*Setting)
	}
}

// ensureConverter ensures converter in place
func (s *Settings) ensureConverter() SettingsName2KeyConverter {
	if s == nil {
		// Just return converter
		return NewSettingsName2KeyConverterPlain()
	}
	if !s.HasConverter() {
		s.SetConverter(NewSettingsName2KeyConverterPlain())
	}
	return s.GetConverter()
}

func (s *Settings) SetConverter(converter SettingsName2KeyConverter) *Settings {
	if s != nil {
		s.converter = converter
	}
	return s
}

func (s *Settings) GetConverter() SettingsName2KeyConverter {
	if s == nil {
		return nil
	}
	return s.converter
}

func (s *Settings) HasConverter() bool {
	return s.GetConverter() != nil
}

// Ensure ensures settings are in place
func (s *Settings) Ensure() *Settings {
	if s == nil {
		return NewSettings()
	}
	return s
}

// Name2Key converts name to storage key. This is the opposite to Key2Name
func (s *Settings) Name2Key(name string) string {
	return s.ensureConverter().Name2Key(name)
}

// Key2Name converts storage key to name. This is the opposite to Name2Key
func (s *Settings) Key2Name(key string) string {
	return s.ensureConverter().Key2Name(key)
}

// Len gets length of the settings
func (s *Settings) Len() int {
	if s == nil {
		return 0
	}
	return len(s.data)
}

// WalkKeys walks over settings with a function. Function receives key and setting.
func (s *Settings) WalkKeys(f func(key string, setting *Setting)) {
	if s == nil {
		return
	}
	if s.Len() == 0 {
		return
	}
	// Walk storage keys
	for key := range s.data {
		f(key, s.GetKey(key))
	}
}

// WalkKeysSafe walks over settings with a function. Function receives key and setting.
func (s *Settings) WalkKeysSafe(f func(key string, setting *Setting)) {
	if s == nil {
		return
	}
	if s.Len() == 0 {
		return
	}
	// Walk storage keys
	keys := s.Keys()
	for _, key := range keys {
		if s.HasKey(key) {
			f(key, s.GetKey(key))
		}
	}
}

// Walk walks over settings with a function. Function receives name and setting.
// Storage key is used internally.
func (s *Settings) Walk(f func(name string, setting *Setting)) {
	s.WalkKeys(func(key string, _setting *Setting) {
		f(s.Key2Name(key), _setting)
	})
}

// WalkSafe walks over settings with a function. Function receives name and setting.
// Storage key is used internally.
func (s *Settings) WalkSafe(f func(name string, setting *Setting)) {
	s.WalkKeysSafe(func(key string, _setting *Setting) {
		f(s.Key2Name(key), _setting)
	})
}

// WalkNames walks over settings with a function. Function receives name.
// Storage key is used internally.
func (s *Settings) WalkNames(f func(name string)) {
	s.WalkKeys(func(key string, _setting *Setting) {
		f(s.Key2Name(key))
	})
}

// HasKey checks whether key setting exists.
func (s *Settings) HasKey(key string) bool {
	if s == nil {
		return false
	}
	if s.Len() == 0 {
		return false
	}
	// Check storage key exists
	_, ok := s.data[key]
	return ok
}

// Has checks whether named setting exists.
// Storage key is used internally.
func (s *Settings) Has(name string) bool {
	return s.HasKey(s.Name2Key(name))
}

// GetKey gets key setting.
func (s *Settings) GetKey(key string) *Setting {
	if s == nil {
		return nil
	}
	if s.Len() == 0 {
		return nil
	}
	// get value by storage key
	return s.data[key]
}

// Get gets named setting.
// Storage key is used internally.
func (s *Settings) Get(name string) *Setting {
	return s.GetKey(s.Name2Key(name))
}

// GetA gets named setting.
// Storage key is used internally.
func (s *Settings) GetA(name string) any {
	return s.GetKey(s.Name2Key(name))
}

// SetKey sets key setting.
func (s *Settings) SetKey(key string, setting *Setting) *Settings {
	if s == nil {
		return s
	}
	s.ensureDataStorage()
	// Set with storage key
	s.data[key] = setting
	return s
}

// Set sets named setting.
// Storage key is used internally.
func (s *Settings) Set(name string, setting *Setting) *Settings {
	return s.SetKey(s.Name2Key(name), setting)
}

// DeleteKey deletes key setting
func (s *Settings) DeleteKey(key string) {
	if s == nil {
		return
	}
	if !s.HasKey(key) {
		return
	}
	// Delete storage key
	delete(s.data, key)
}

// Delete deletes named setting
func (s *Settings) Delete(name string) {
	s.DeleteKey(s.Name2Key(name))
}

// IsZero checks whether settings is zero
func (s *Settings) IsZero() bool {
	if s == nil {
		return true
	}
	return s.Len() == 0
}

// SetIfNotExists sets named setting
func (s *Settings) SetIfNotExists(name string, setting *Setting) *Settings {
	if s == nil {
		return s
	}
	if !s.Has(name) {
		s.Set(name, setting)
	}
	return s
}

// SetScalarsFromMap sets multiple scalars from map
func (s *Settings) SetScalarsFromMap(m map[string]string) *Settings {
	// Copy values from the map
	for name, value := range m {
		s.Set(name, NewSettingScalar(value))
	}
	return s
}

// Keys gets keys of the settings in alphabetical order
func (s *Settings) Keys() (keys []string) {
	s.WalkKeys(func(key string, setting *Setting) {
		keys = append(keys, key)
	})

	// Sort keys to ensure deterministic ordering for Kubernetes manifest stability.
	// Consistent ordering prevents unnecessary resource updates during reconciliation.
	sort.Strings(keys)
	return keys
}

// Names gets names of the settings
func (s *Settings) Names() (names []string) {
	s.Walk(func(name string, setting *Setting) {
		names = append(names, name)
	})
	return names
}

// Prefixes gets prefixes of the settings
func (s *Settings) Prefixes(unique bool) (prefixes []string) {
	s.WalkKeys(func(key string, setting *Setting) {
		if prefix, err := getPrefixFromPath(key); err == nil {
			prefixes = append(prefixes, prefix)
		}
	})

	if unique {
		prefixes = util.Unique(prefixes)
	}

	sort.Strings(prefixes)
	return prefixes
}

// Groups gets groups of the settings
func (s *Settings) Groups() []string {
	return s.Prefixes(true)
}

// UnmarshalJSON unmarshal JSON
func (s *Settings) UnmarshalJSON(data []byte) error {
	return s.unmarshal(data, json.Unmarshal)
}

// MarshalJSON marshals JSON
func (s *Settings) MarshalJSON() ([]byte, error) {
	return s.marshal(json.Marshal)
}

//// UnmarshalYAML unmarshal YAML
//func (s *Settings) UnmarshalYAML(data []byte) error {
//	return s.unmarshal(data, yaml.Unmarshal)
//}

//// MarshalYAML marshals YAML
//func (s *Settings) MarshalYAML() ([]byte, error) {
//	return s.marshal(yaml.Marshal)
//}

// unmarshal
func (s *Settings) unmarshal(data []byte, unmarshaller func(data []byte, v any) error) error {
	if s == nil {
		return fmt.Errorf("unable to unmarshal with nil")
	}

	// Prepare untyped map at first
	type untypedMapType map[string]any
	var untypedMap untypedMapType

	// Provided binary data is expected to unmarshal into untyped map, because settings are map-like struct
	if err := unmarshaller(data, &untypedMap); err != nil {
		return err
	}

	// Entries are expected to exist
	if len(untypedMap) == 0 {
		return nil
	}

	// Create entries from untyped map in result settings
	for key, untyped := range untypedMap {
		if setting, err := NewSettingFromAny(untyped); err == nil {
			s.SetKey(key, setting)
		} else {
			// Unknown type of entry in untyped map
			// Should error be reported?
			// Skip for now
		}
	}

	return nil
}

// marshal
func (s *Settings) marshal(marshaller func(v any) ([]byte, error)) ([]byte, error) {
	if s == nil {
		return marshaller(nil)
	}

	raw := make(map[string]any)
	s.WalkKeys(func(key string, setting *Setting) {
		raw[key] = setting.AsAny()
	})

	return marshaller(raw)
}

// getInt32Ptr gets Int32 pointer value
func (s *Settings) getInt32Ptr(name string) *types.Int32 {
	return s.Get(name).ScalarInt32Ptr()
}

// ListenerPorts caches common listener paths and their resolution for one pass.
type ListenerPorts struct {
	settings *Settings
	paths    []string
	Ports    map[string]*types.Int32
	bound    map[string]map[int32]bool
}

// Binds reports whether a composable listener already provides this binding.
func (p ListenerPorts) Binds(key string, port int32) bool {
	return p.bound[key][port]
}

// GetListenerPorts resolves the common settings once before walking hosts.
func (s *Settings) GetListenerPorts() ListenerPorts {
	return ListenerPorts{}.ForHost(s)
}

// ForHost overlays individual fields so references see the effective definitions.
func (common ListenerPorts) ForHost(local *Settings) ListenerPorts {
	if local.Len() == 0 {
		return common
	}
	var paths []string
	override := false
	local.WalkNames(func(path string) {
		if strings.HasPrefix(path, "protocols/") {
			override = true
			if strings.HasSuffix(path, "/port") {
				paths = append(paths, path)
			}
		}
	})
	legacy := map[string]string{
		"tcp":        "tcp_port",
		"tcp_secure": "tcp_port_secure",
		"http":       "http_port",
		"https":      "https_port",
	}
	for _, key := range legacy {
		override = override || local.Has(key)
	}
	if !override {
		return common
	}
	get := func(path string) *Setting {
		if local.Has(path) {
			return local.Get(path)
		}
		return common.settings.Get(path)
	}
	ports := make(map[string]*types.Int32)
	bound := make(map[string]map[int32]bool)
	for _, key := range legacy {
		if setting := get(key); setting != nil {
			ports[key] = setting.ScalarInt32Ptr()
		}
	}

	resolved := make(map[string]string)
	var resolve func(string) string
	resolve = func(name string) string {
		if kind, ok := resolved[name]; ok {
			return kind
		}
		// A repeated reference on the current path is a cycle.
		resolved[name] = ""
		path := "protocols/" + name + "/"
		kind := get(path + "type").ScalarString()
		impl := get(path + "impl").ScalarString()
		switch kind {
		case "tcp", "http":
			if impl == "" {
				resolved[name] = kind
			}
		case "", "tls":
			if impl == "" || strings.Contains(impl, "/") {
				return ""
			}
			base := resolve(impl)
			if kind == "" {
				resolved[name] = base
			} else if base == "tcp" {
				resolved[name] = "tcp_secure"
			} else if base == "http" {
				resolved[name] = "https"
			}
		default:
			// Other layers, including proxy1, cannot serve ordinary clients.
			return ""
		}
		return resolved[name]
	}

	selected := make(map[string]string)
	localKinds := make(map[string]bool)
	consider := func(path string, inherited bool) {
		name, ok := strings.CutSuffix(strings.TrimPrefix(path, "protocols/"), "/port")
		if !ok || name == "" || strings.Contains(name, "/") {
			return
		}
		port := get(path).ScalarInt()
		if port < 1 || port > 65535 {
			return
		}
		kind := resolve(name)
		key := legacy[kind]
		if kind == "" {
			return
		}
		// Even an ambiguous choice can already occupy the fallback port.
		if bound[key] == nil {
			bound[key] = make(map[int32]bool)
		}
		bound[key][int32(port)] = true
		if get(key) != nil {
			// An explicit legacy setting selects the port, even if already bound.
			return
		}
		if !inherited {
			localKinds[kind] = true
		} else if localKinds[kind] {
			return
		}
		// A matching conventional name wins regardless of traversal order.
		if previous, found := selected[kind]; !found || name == kind {
			selected[kind] = name
			ports[key] = types.NewInt32(int32(port))
		} else if previous != kind {
			selected[kind] = "" // ambiguous
			delete(ports, key)
		}
	}
	for _, path := range paths {
		consider(path, false)
	}
	for _, path := range common.paths {
		if !local.Has(path) {
			consider(path, true)
		}
	}
	return ListenerPorts{settings: local, paths: paths, Ports: ports, bound: bound}
}

// GetTCPPort gets TCP port from settings
func (s *Settings) GetTCPPort() *types.Int32 {
	return s.GetListenerPorts().Ports["tcp_port"]
}

// GetTCPPortSecure gets TCP port secure from settings
func (s *Settings) GetTCPPortSecure() *types.Int32 {
	return s.GetListenerPorts().Ports["tcp_port_secure"]
}

// GetHTTPPort gets HTTP port from settings
func (s *Settings) GetHTTPPort() *types.Int32 {
	return s.GetListenerPorts().Ports["http_port"]
}

// GetHTTPSPort gets HTTPS port from settings
func (s *Settings) GetHTTPSPort() *types.Int32 {
	return s.GetListenerPorts().Ports["https_port"]
}

// GetInterserverHTTPPort gets interserver HTTP port from settings
func (s *Settings) GetInterserverHTTPPort() *types.Int32 {
	return s.getInt32Ptr("interserver_http_port")
}

// GetZKPort gets Zookeeper port from settings
func (s *Settings) GetZKPort() *types.Int32 {
	return s.getInt32Ptr("keeper_server/tcp_port")
}

// GetZKPortSecure gets Zookeeper secure (TLS) port from settings
func (s *Settings) GetZKPortSecure() *types.Int32 {
	return s.getInt32Ptr("keeper_server/tcp_port_secure")
}

// GetRaftPort gets Raft port from settings
func (s *Settings) GetRaftPort() *types.Int32 {
	return s.getInt32Ptr("keeper_server/raft_configuration/server/port")
}

// MergeFrom merges `from` into the receiver: override replaces a key the receiver already has, fill-empty keeps it
func (s *Settings) MergeFrom(from *Settings, _type MergeType) *Settings {
	if from.Len() == 0 {
		return s
	}

	s = s.Ensure()
	set := s.SetIfNotExists
	if _type == MergeTypeOverrideByNonEmptyValues {
		set = s.Set
	}
	from.Walk(func(key string, setting *Setting) {
		set(key, setting.Clone())
	})

	return s
}

// MergeFromCB merges settings from src approved by filtering callback function
func (s *Settings) MergeFromCB(src *Settings, filter func(key string, setting *Setting) bool) *Settings {
	if src.Len() == 0 {
		return s
	}

	src.Walk(func(key string, setting *Setting) {
		if filter(key, setting) {
			// Accept this setting
			s = s.Ensure().Set(key, setting.Clone())
		}
	})

	return s
}

// GetSection returns map of the specified settings section
func (s *Settings) GetSection(section SettingsSection, includeSettingWithNoSectionSpecified bool) (values map[string]string) {
	if s == nil {
		return nil
	}

	s.WalkKeys(func(key string, setting *Setting) {
		_section, err := GetSectionFromPath(key)
		switch {
		case (err == nil) && !_section.Equal(section):
			// Section is specified in this key.
			// And this is not the section we are looking for, skip to the next
			return
		case (err != nil) && (err != errorNoSectionSpecified):
			// We have a complex error, skip to the next
			return
		case (err == errorNoSectionSpecified) && !includeSettingWithNoSectionSpecified:
			// Section is not specified in this key.
			// We are not ready to include setting with unspecified section, skip to the next
			return
		}

		// Looks like we are ready to include this setting into the result set

		filename, err := getFilenameFromPath(key)
		if err != nil {
			// We need to have filename specified
			return
		}

		if !setting.IsScalar() {
			// We are ready to accept scalars only
			return
		}

		if values == nil {
			// Lazy load
			values = make(map[string]string)
		}

		// Fetch file content
		values[filename] = setting.ScalarString()
	})

	return values
}

// Filter filters settings according to include and exclude lists
func (s *Settings) Filter(
	includeSections []SettingsSection,
	excludeSections []SettingsSection,
	includeSettingWithNoSectionSpecified bool,
) (res *Settings) {
	if s.Len() == 0 {
		return res
	}

	s.WalkKeys(func(key string, _ *Setting) {
		section, err := GetSectionFromPath(key)

		if (err != nil) && (err != errorNoSectionSpecified) {
			// We have a complex error, skip to the next
			return
		}
		if (err == errorNoSectionSpecified) && !includeSettingWithNoSectionSpecified {
			// We are not ready to include unspecified section, skip to the next
			return
		}

		// No include sections specified is treated as 'include by default'
		include := section.In(includeSections) || (includeSections == nil)
		exclude := section.In(excludeSections)

		if !include || exclude {
			// This is not the section we are looking for, skip to the next
			return
		}

		// We'd like to get this setting
		res = res.Ensure().SetKey(key, s.GetKey(key))
	})

	return res
}

// AsSortedSliceOfStrings return settings as sorted strings
func (s *Settings) AsSortedSliceOfStrings() []string {
	if s == nil {
		return nil
	}

	// Sort keys
	var keys []string
	s.WalkKeys(func(key string, _ *Setting) {
		keys = append(keys, key)
	})
	sort.Strings(keys)

	var res []string

	// Walk over sorted keys
	for _, key := range keys {
		res = append(res, key)
		res = append(res, s.GetKey(key).StringFull())
	}

	return res
}

// +k8s:deepcopy-gen=false
type SettingsNormalizerOptions struct {
	Replacers []*util.Replacer
}

// Normalize normalizes settings
func (s *Settings) Normalize(_opts ...*SettingsNormalizerOptions) *Settings {
	s.normalizeKeys()
	if len(_opts) > 0 {
		opts := _opts[0]
		macros := util.NewReplacerFrom(opts.Replacers...)
		s.applyMacrosOnKeys(macros)
		s.applyMacrosOnValues(macros)
	}
	return s
}

// normalizeKeys normalizes keys in settings, treating them as paths
func (s *Settings) normalizeKeys() {
	if s.Len() == 0 {
		return
	}

	var keysToNormalize []string

	// Find entries with keys to normalize
	s.WalkKeys(func(key string, _ *Setting) {
		if _, modified := normalizeKeyAsPath(key); modified {
			// Normalization changed something. This path has to be normalized
			keysToNormalize = append(keysToNormalize, key)
		}
	})

	// Add entries with normalized keys
	for _, unNormalizedKey := range keysToNormalize {
		normalizedKey, _ := normalizeKeyAsPath(unNormalizedKey)
		s.SetKey(normalizedKey, s.GetKey(unNormalizedKey))
	}

	// Delete entries with un-normalized keys
	for _, unNormalizedKey := range keysToNormalize {
		s.DeleteKey(unNormalizedKey)
	}
}

// applyMacrosOnKeys - applies macros on keys. Values are kept intact
func (s *Settings) applyMacrosOnKeys(macros *util.Replacer) {
	if s.Len() == 0 {
		return
	}

	var keysToModify []string

	// Find keys which are to be modified
	s.WalkKeys(func(key string, _ *Setting) {
		if _, modified := macros.LineEx(key); modified {
			// Applied macros will modify the key
			keysToModify = append(keysToModify, key)
		}
	})

	// Add entries with modified keys [modified key] => value
	for _, originalKey := range keysToModify {
		modifiedKey := macros.Line(originalKey)
		s.SetKey(modifiedKey, s.GetKey(originalKey))
	}

	// Delete entries with before-modification keys
	for _, beforeModificationKey := range keysToModify {
		s.DeleteKey(beforeModificationKey)
	}
}

// applyMacrosOnValues - applies macros on values. Keys are kept intact
func (s *Settings) applyMacrosOnValues(macros *util.Replacer) {
	s.Walk(func(name string, setting *Setting) {
		setting.ApplyMacros(macros)
	})
}

const xmlTagClickHouse = "clickhouse"

// ClickHouseConfig produces ClickHouse config
func (s *Settings) ClickHouseConfig(_prefix ...string) string {
	if s.Len() == 0 {
		return ""
	}

	prefix := ""
	if len(_prefix) > 0 {
		prefix = _prefix[0]
	}

	b := &bytes.Buffer{}
	// <clickhouse>
	//   XML code
	// </clickhouse>
	util.Iline(b, 0, "<"+xmlTagClickHouse+">")
	xml.GenerateFromSettings(b, s, prefix)
	util.Iline(b, 0, "</"+xmlTagClickHouse+">")

	return b.String()
}

// normalizeKeyAsPath normalizes key which is treated as a path
// Normalized key looks like 'a/b/c'
// Used in in .spec.configuration.{users, profiles, quotas, settings, files} sections
func normalizeKeyAsPath(path string) (string, bool) {
	// Find all multi-'/' values (like '//')
	re := regexp.MustCompile("//+")

	// Squash all multi-'/' values (like '//') to single-'/'
	normalized := re.ReplaceAllString(path, "/")
	// Cut all leading and trailing '/', so the result would be 'a/b/c'
	normalized = strings.Trim(normalized, "/")

	return normalized, normalized != path
}

// getPrefixFromPath
func getPrefixFromPath(path string) (string, error) {
	parts := strings.Split(path, "/")
	if len(parts) < 2 {
		// We need to have path to be at least 2 entries in order to have prefix
		return "", errorNoPrefixSpecified
	}

	// Extract the first component from the path
	prefix := parts[0]
	if prefix == "" {
		return "", errorNoPrefixSpecified
	}

	return prefix, nil
}

// getSuffixFromPath
func getSuffixFromPath(path string) (string, error) {
	parts := strings.Split(path, "/")
	if len(parts) < 1 {
		// We need to have path to be at least one entry - which will be the suffix
		return "", errorNoSuffixSpecified
	}

	// Extract the last component from the path
	suffix := parts[len(parts)-1]
	if suffix == "" {
		// We need to have path to be at least one entry - which will be the suffix
		return "", errorNoSuffixSpecified
	}

	return suffix, nil
}

// GetSectionFromPath
func GetSectionFromPath(path string) (SettingsSection, error) {
	// String representation of the section
	section, err := getPrefixFromPath(path)
	if err != nil {
		// We need to have path to be at least 'section/file.name'
		return SectionEmpty, errorNoSectionSpecified
	}

	// Check dir names to determine which section path points to
	configDir := section
	switch {
	case strings.EqualFold(configDir, CommonConfigDirClickHouse):
		return SectionCommon, nil
	case strings.EqualFold(configDir, UsersConfigDirClickHouse):
		return SectionUsers, nil
	case strings.EqualFold(configDir, HostConfigDirClickHouse):
		return SectionHost, nil
	case strings.EqualFold(configDir, CommonConfigDirKeeper):
		return SectionCommon, nil
	case strings.EqualFold(configDir, UsersConfigDirKeeper):
		return SectionUsers, nil
	case strings.EqualFold(configDir, HostConfigDirKeeper):
		return SectionHost, nil
	}

	{
		// TODO - either provide example or just remove this part
		// Check explicitly specified sections. This is never(?) used
		section := NewSettingsSectionFromString(section)
		switch {
		case SectionCommon.Equal(section):
			return SectionCommon, nil
		case SectionUsers.Equal(section):
			return SectionUsers, nil
		case SectionHost.Equal(section):
			return SectionHost, nil
		}
	}

	return SectionEmpty, fmt.Errorf("unknown section specified %v", section)
}

// getFilenameFromPath
func getFilenameFromPath(path string) (string, error) {
	return getSuffixFromPath(path)
}

// listModifiedSettingsPaths makes list of paths that were modified between two settings.
// Ex.:
// confid.d/setting1
// confid.d/setting2
func listModifiedSettingsPaths(a, b *Settings, path *messagediff.Path, value interface{}) (paths []string) {
	if settings, ok := (value).(*Settings); ok {
		// Provided `value` is of type api.Settings, which means that the whole
		// settings such as 'files' or 'settings' is being either added or removed
		if settings == nil {
			// Completely removed settings such as 'files' or 'settings', so the value changed from Settings to nil
			// List all entries from settings that are removed
			for _, name := range a.Keys() {
				paths = append(paths, name)
			}
		} else {
			// Introduced new settings such as 'files' or 'settings', so the value changed from nil to Settings
			// List all entries from settings that is added
			for _, name := range b.Keys() {
				paths = append(paths, name)
			}
		}
	} else {
		// Provided `value` is not of type api.Settings, thus expecting it to be a piece of settings.
		// Modify (without full removal or addition) settings such as 'files' or 'settings',
		// something is still left in the remaining part of settings in case of deletion or added in case of addition.
		// Build string representation of path to updated element
		var pathElements []string
		for _, pathNode := range *path {
			switch mk := pathNode.(type) {
			case messagediff.MapKey:
				switch pathElement := mk.Key.(type) {
				case string:
					pathElements = append(pathElements, pathElement)
				}
			}
		}
		paths = append(paths, strings.Join(pathElements, "/"))
	}

	return paths
}

// listPrefixedModifiedSettingsPaths makes list of paths that were modified between two settings.
// Each entry in the list is prefixed with the specified `pathPrefix`
// Ex.: `prefix` = file
// file/setting1
// file/setting2
func listPrefixedModifiedSettingsPaths(a, b *Settings, pathPrefix string, path *messagediff.Path, value interface{}) (paths []string) {
	return util.Prefix(listModifiedSettingsPaths(a, b, path, value), pathPrefix+"/")
}

// ListAffectedSettingsPathsFromDiff makes list of paths that were modified between two settings prefixed with the specified `prefix`
// Ex.: `prefix` = file
// file/setting1
// file/setting2
func ListAffectedSettingsPathsFromDiff(a, b *Settings, diff *messagediff.Diff, prefix string) (paths []string) {
	for path, value := range diff.Added {
		paths = append(paths, listPrefixedModifiedSettingsPaths(a, b, prefix, path, value)...)
	}
	for path, value := range diff.Removed {
		paths = append(paths, listPrefixedModifiedSettingsPaths(a, b, prefix, path, value)...)
	}
	for path, value := range diff.Modified {
		paths = append(paths, listPrefixedModifiedSettingsPaths(a, b, prefix, path, value)...)
	}
	return paths
}
