package config

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"
)

// Key is one server setting as a reader of the manifest needs it: where it sits in
// the YAML file, the environment variable that sets it, its type and its default.
type Key struct {
	// YAML is the dotted path in the configuration file ("server.max_conns"); empty
	// for a setting the file never carries, such as the root password.
	YAML string `json:"yaml,omitempty"`
	// Env is the environment variable; empty for a setting only the file carries.
	Env string `json:"env,omitempty"`
	// Type is "integer", "boolean", "string", "duration" or "list".
	Type string `json:"type"`
	// Default is the value DefaultConfig holds, in the text a file would hold it;
	// empty when the default is the zero value or is worked out from the machine.
	Default string `json:"default,omitempty"`
}

// handReadKeys are the variables the server reads by hand, with no Config field and
// so no struct tag for Keys to walk. This is the one list of them; the source scan in
// keys_test.go fails when a variable is read and appears neither here, in a Config
// tag, in the removed keys nor in that test's named exclusions.
var handReadKeys = []Key{
	{Env: PathEnv, Type: "string"},
	{Env: rootPasswordFileEnv, Type: "string"},
}

// machineDependentDefaults are settings whose DefaultConfig value is worked
// out from the host when the config loads, so Keys leaves Default empty: one
// host's CPU count is not a default a file or manifest can carry.
var machineDependentDefaults = map[string]bool{
	"HOARDDB_AUTH_MAX_DERIVATIONS": true,
}

// Keys walks Config and lists every setting that has a YAML path or an environment
// variable, then adds handReadKeys, sorted. It reads the struct tags and
// DefaultConfig, so a field added to Config reaches the manifest without anyone
// retyping it.
func Keys() []Key {
	var keys []Key
	walkKeys(reflect.ValueOf(DefaultConfig()).Elem(), "", &keys)
	keys = append(keys, handReadKeys...)
	sort.Slice(keys, func(i, j int) bool {
		return keys[i].YAML+"\x00"+keys[i].Env < keys[j].YAML+"\x00"+keys[j].Env
	})
	return keys
}

func walkKeys(value reflect.Value, prefix string, keys *[]Key) {
	valueType := value.Type()
	for i := 0; i < valueType.NumField(); i++ {
		field := valueType.Field(i)
		yamlName := strings.Split(field.Tag.Get("yaml"), ",")[0]
		if field.Type.Kind() == reflect.Struct {
			walkKeys(value.Field(i), prefix+yamlName+".", keys)
			continue
		}
		env := field.Tag.Get("env")
		if env == "-" {
			env = ""
		}
		if yamlName == "-" {
			yamlName = ""
		} else if yamlName != "" {
			yamlName = prefix + yamlName
		}
		if env == "" && yamlName == "" {
			continue
		}
		defaultText := keyDefault(value.Field(i))
		if machineDependentDefaults[env] {
			defaultText = ""
		}
		*keys = append(*keys, Key{YAML: yamlName, Env: env, Type: keyType(field.Type), Default: defaultText})
	}
}

// keyType names a field's type in the words a configuration file uses.
func keyType(fieldType reflect.Type) string {
	if fieldType.Kind() == reflect.Pointer {
		fieldType = fieldType.Elem()
	}
	// A time.Duration is an int64 to reflect, but a file holds it as "30s".
	if fieldType == reflect.TypeOf(time.Duration(0)) {
		return "duration"
	}
	switch fieldType.Kind() {
	case reflect.Bool:
		return "boolean"
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return "integer"
	case reflect.Slice:
		return "list"
	default:
		return "string"
	}
}

// keyDefault renders a default the way a file would hold it. A zero value, a nil
// pointer and a list are left empty: their real default is "unset" or is decided at
// load time, and the defaults page says which.
func keyDefault(value reflect.Value) string {
	if value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return ""
		}
		value = value.Elem()
	}
	if value.IsZero() || value.Kind() == reflect.Slice {
		return ""
	}
	return fmt.Sprint(value.Interface())
}
