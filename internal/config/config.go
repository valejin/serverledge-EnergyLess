package config

import (
	"log"
	"path/filepath"
	"strconv"

	"github.com/spf13/viper"
)

var DefaultConfigFileName = "serverledge-conf"

// Get returns the configured value for a given key or the specified default.
func Get(key string, defaultValue interface{}) interface{} {
	if viper.IsSet(key) {
		return viper.Get(key)
	} else {
		return defaultValue
	}
}

func GetInt(key string, defaultValue int) int {
	if viper.IsSet(key) {
		return viper.GetInt(key)
	} else {
		return defaultValue
	}
}

func GetFloat(key string, defaultValue float64) float64 {
	if viper.IsSet(key) {
		return viper.GetFloat64(key)
	} else {
		return defaultValue
	}
}

func GetString(key string, defaultValue string) string {
	if viper.IsSet(key) {
		return viper.GetString(key)
	} else {
		return defaultValue
	}
}

func GetBool(key string, defaultValue bool) bool {
	if viper.IsSet(key) {
		return viper.GetBool(key)
	} else {
		return defaultValue
	}
}

// GetStringSlice returns the configured list of strings for a key, or nil.
func GetStringSlice(key string) []string {
	if viper.IsSet(key) {
		return viper.GetStringSlice(key)
	}
	return nil
}

// RemoteAreas returns the cloud areas used for offloading: the list in
// registry.remote.areas if set, otherwise registry.remote.area alone. The
// primary area (registry.remote.area) is always first, duplicates removed.
func RemoteAreas() []string {
	var areas []string
	seen := map[string]bool{}
	add := func(a string) {
		if a != "" && !seen[a] {
			seen[a] = true
			areas = append(areas, a)
		}
	}
	add(GetString(REGISTRY_REMOTE_AREA, ""))
	for _, a := range GetStringSlice(REGISTRY_REMOTE_AREAS) {
		add(a)
	}
	return areas
}

// GetStringMapFloat64 reads a map of numbers (e.g. area -> value). YAML gives
// integers (400) as int and decimals (0.5) as float64: both are accepted, as
// well as numeric strings.
func GetStringMapFloat64(key string) map[string]float64 {
	raw := viper.GetStringMap(key)
	if raw == nil {
		return make(map[string]float64)
	}

	m := make(map[string]float64)
	for k, v := range raw {
		switch vTyped := v.(type) {
		case float64:
			m[k] = vTyped
		case float32:
			m[k] = float64(vTyped)
		case int:
			m[k] = float64(vTyped)
		case int64:
			m[k] = float64(vTyped)
		case int32:
			m[k] = float64(vTyped)
		case uint:
			m[k] = float64(vTyped)
		case uint64:
			m[k] = float64(vTyped)
		case string:
			vfloat, err := strconv.ParseFloat(vTyped, 64)
			if err != nil {
				log.Printf("Invalid float value for key %s: %v", k, v)
				continue
			}
			m[k] = vfloat
		default:
			log.Printf("Invalid value for key %s: %v (%T)", k, v, v)
			continue
		}
	}

	return m
}

// ReadConfiguration reads a configuration file stored in one of the predefined paths.
func ReadConfiguration(fileName string) {
	// paths where the config file can be placed
	viper.AddConfigPath("/etc/serverledge/")
	viper.AddConfigPath("$HOME/")
	viper.AddConfigPath(".")

	if fileName != "" {
		parentDir := filepath.Dir(fileName)
		baseName := filepath.Base(fileName)
		extension := filepath.Ext(baseName)
		baseNameNoExt := baseName[0 : len(baseName)-len(extension)]

		viper.SetConfigName(baseNameNoExt) //custom name of config file (without extension)
		viper.AddConfigPath(parentDir)
	} else {
		viper.SetConfigName(DefaultConfigFileName) // default name of config file (without extension)
	}

	if err := viper.ReadInConfig(); err != nil {
		if _, ok := err.(viper.ConfigFileNotFoundError); ok {
			// No configuration file parsed
		} else {
			log.Printf("Config file parsing failed!\n")
		}
	}
}
