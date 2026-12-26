package workflow

import (
	"bytes"
	"testing"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/metrics"
	"github.com/spf13/viper"
)

// [punto 38] Aree cloud: quella principale per prima, poi le altre, senza doppioni.
func TestRemoteAreas(t *testing.T) {
	viper.Set(config.REGISTRY_REMOTE_AREA, "cloud_region_a")
	viper.Set(config.REGISTRY_REMOTE_AREAS, []string{"cloud_region_b", "cloud_region_a"})
	defer viper.Set(config.REGISTRY_REMOTE_AREAS, nil)
	defer viper.Set(config.REGISTRY_REMOTE_AREA, nil)

	got := config.RemoteAreas()
	if len(got) != 2 || got[0] != "cloud_region_a" || got[1] != "cloud_region_b" {
		t.Fatalf("aree cloud = %v, attese [cloud_region_a cloud_region_b]", got)
	}
	viper.Set(config.REGISTRY_REMOTE_AREAS, nil)
	if got := config.RemoteAreas(); len(got) != 1 || got[0] != "cloud_region_a" {
		t.Errorf("senza registry.remote.areas: %v, attesa solo l'area principale", got)
	}
}

func TestCloudKey(t *testing.T) {
	if !isCloudKey(cloudKey("cloud_region_b")) || !isCloudKey("CLOUD") || isCloudKey("edge-b") {
		t.Error("isCloudKey non riconosce correttamente le chiavi")
	}
}

// Ogni candidato cloud usa i tempi misurati nella propria area.
func TestEstimateExecTimePerCloudArea(t *testing.T) {
	rm := metrics.RetrievedMetrics{
		AvgCloudRegionExecutionTime: map[string]map[string]float64{
			"cloud_region_a": {"f": 0.2},
			"cloud_region_b": {"f": 0.5},
		},
	}
	a := elCandidate{key: cloudKey("cloud_region_a"), area: "cloud_region_a"}
	b := elCandidate{key: cloudKey("cloud_region_b"), area: "cloud_region_b"}
	if got := estimateExecTime(rm, a, "f"); got != 0.2 {
		t.Errorf("area A: %v, atteso 0.2", got)
	}
	if got := estimateExecTime(rm, b, "f"); got != 0.5 {
		t.Errorf("area B: %v, atteso 0.5", got)
	}
	if got := estimateExecTime(rm, b, "g"); got != 0 {
		t.Errorf("funzione senza misure: %v, atteso 0", got)
	}
}

// Banda e latenza per area cloud: l'area lontana ha trasferimenti piu' lenti.
func TestPerCloudAreaBandwidthLatency(t *testing.T) {
	viper.Set(cloudBandwidthKey, map[string]interface{}{"cloud_region_a": 400.0, "cloud_region_b": 100.0})
	viper.Set(cloudLatencyKey, map[string]interface{}{"cloud_region_a": 15.0, "cloud_region_b": 50.0})
	defer viper.Set(cloudBandwidthKey, nil)
	defer viper.Set(cloudLatencyKey, nil)

	edge := elCandidate{key: "edge-b", area: "ROME"}
	a := elCandidate{key: cloudKey("cloud_region_a"), area: "cloud_region_a"}
	b := elCandidate{key: cloudKey("cloud_region_b"), area: "cloud_region_b"}
	if linkBandwidthMbps(edge, a) != 400 || linkBandwidthMbps(b, edge) != 100 {
		t.Error("banda per area non applicata")
	}
	if linkLatencySec(edge, a) != 0.015 || linkLatencySec(edge, b) != 0.05 || linkLatencySec(edge, edge) != 0 {
		t.Error("latenza per area non applicata")
	}
	policy := &EnergyLessPolicy{}
	ta, _ := policy.hop(edge, a, 1_000_000) // 1 MB
	tb, _ := policy.hop(edge, b, 1_000_000)
	// A: 8 Mbit / 400 Mbps + 0,015 = 0,035 s; B: 8 / 100 + 0,05 = 0,13 s
	if ta.seconds < 0.0349 || ta.seconds > 0.0351 || tb.seconds < 0.1299 || tb.seconds > 0.1301 {
		t.Errorf("tempi di trasferimento: A %v, B %v", ta.seconds, tb.seconds)
	}
}

// [punto 38] Le mappe area -> valore lette da YAML: gli interi (400) arrivano
// come int e prima venivano scartati ("Invaid value for key ..."), così banda e
// latenza per area restavano ai valori di default.
func TestStringMapFloat64FromYAMLInts(t *testing.T) {
	viper.SetConfigType("yaml")
	yamlConf := []byte("workflow.offloading.policy.energyless.cloud.bandwidth:\n  cloud_region_a: 100\n  cloud_region_b: 400.5\n")
	if err := viper.MergeConfig(bytes.NewReader(yamlConf)); err != nil {
		t.Fatalf("lettura YAML: %v", err)
	}
	defer viper.Set(cloudBandwidthKey, nil)

	got := config.GetStringMapFloat64(cloudBandwidthKey)
	if got["cloud_region_a"] != 100 || got["cloud_region_b"] != 400.5 {
		t.Fatalf("banda per area = %v, attesa map[cloud_region_a:100 cloud_region_b:400.5]", got)
	}
}
