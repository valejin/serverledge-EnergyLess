package workflow

import (
	"math"
	"testing"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/spf13/viper"
)

// [punto 37] Costo di esecuzione = region.cost ($/GB-s) × memoria (GB) × tempo (s).
func TestExecutionCostPerGBSecond(t *testing.T) {
	viper.Set(config.WORKFLOW_OFFLOADING_POLICY_REGION_COST, map[string]interface{}{"cloud_green": 0.00003, "rome": 0.0})
	defer viper.Set(config.WORKFLOW_OFFLOADING_POLICY_REGION_COST, nil)

	mem := functionMemoryGB(&function.Function{MemoryMB: 512})
	if mem != 0.5 {
		t.Fatalf("memoria 512 MB = %v GB, attesi 0.5", mem)
	}
	// esempio del documento: 512 MB, 2 s, 0,00003 $/GB-s -> 0,00003 $
	if got := executionCost("CLOUD_GREEN", mem, 2); math.Abs(got-0.00003) > 1e-12 {
		t.Errorf("costo = %v, atteso 0.00003", got)
	}
	if got := executionCost("ROME", mem, 2); got != 0 {
		t.Errorf("edge: costo = %v, atteso 0", got)
	}
	if got := executionCost("altra", mem, 2); got != 0 {
		t.Errorf("area senza costo: %v, atteso 0", got)
	}
	if functionMemoryGB(nil) != 0 {
		t.Error("funzione nil: memoria attesa 0")
	}
}
