package workflow

import (
	"math"
	"testing"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/spf13/viper"
)

func nearly(a, b float64) bool { return math.Abs(a-b) <= 1e-9*math.Max(1, math.Abs(b)) }

// [punto 41] Il consuntivo di un task è esecuzione misurata + trasferimenti.
func TestRealTaskUsage(t *testing.T) {
	viper.Set(config.WORKFLOW_OFFLOADING_POLICY_REGION_COST, map[string]interface{}{"cloud_region_a": 0.00003})
	defer viper.Set(config.WORKFLOW_OFFLOADING_POLICY_REGION_COST, nil)

	// 400 W / 8 core = 50 W per core; 0,1 s -> 5 J di esecuzione
	c := elCandidate{key: "n", area: "cloud_region_a", procPowerW: 400, cores: 8, co2Intensity: 360}
	est := &elEstimate{candidate: c, memoryGB: 0.5}

	e, g, cost := realTaskUsage(est, 0.1)
	if !nearly(e, 5) || !nearly(g, 5/3.6e6*360) || !nearly(cost, 0.00003*0.5*0.1) {
		t.Errorf("senza trasferimenti: %v J, %v g, %v $", e, g, cost)
	}

	est.transferJoules, est.transferCarbonG, est.transferCost = 1.5, 0.002, 0.0001
	e, g, cost = realTaskUsage(est, 0.1)
	if !nearly(e, 6.5) || !nearly(g, 5/3.6e6*360+0.002) || !nearly(cost, 0.00003*0.5*0.1+0.0001) {
		t.Errorf("con trasferimenti: %v J, %v g, %v $", e, g, cost)
	}
}

// [punto 41] Trasferimento di un'immagine dall'origine a un altro edge: energia
// e CO2 usano trasmissione del mittente e ricezione del destinatario; sullo
// stesso nodo il trasferimento è zero.
func TestTransferEnergyForImages(t *testing.T) {
	policy := &EnergyLessPolicy{}
	origin := elCandidate{key: "edge-a", isLocal: true, area: "ROME", co2Intensity: 300, txEnergyJPerByte: 51200e-9, rxEnergyJPerByte: 30720e-9}
	other := elCandidate{key: "edge-b", area: "ROME", co2Intensity: 300, txEnergyJPerByte: 51200e-9, rxEnergyJPerByte: 30720e-9}
	flow := elDataFlow{origin: origin, inputs: []elDataSource{{loc: origin, bytes: 100000, item: "Start"}}}

	tr, ok := policy.transferEstimate(flow, other, 0, nil)
	if !ok {
		t.Fatal("trasferimento non fattibile")
	}
	want := 100000 * (51200e-9 + 30720e-9) // 8,192 J
	if !nearly(tr.energyJ, want) || !nearly(tr.carbonG, want/3.6e6*300) {
		t.Errorf("trasferimento: %v J, %v g; attesi %v J", tr.energyJ, tr.carbonG, want)
	}
	if tr, _ := policy.transferEstimate(flow, origin, 0, nil); tr.energyJ != 0 {
		t.Errorf("stesso nodo: %v J, attesi 0", tr.energyJ)
	}
}
