package workflow

import (
	"math"
	"testing"

	"github.com/serverledge-faas/serverledge/internal/function"
)

// Test del punto 30 (fattore correttivo dell'accuratezza), senza etcd.

func TestAccuracyCorrectionFactor(t *testing.T) {
	cases := []struct {
		beta, gamma float64
		n           int
		last        bool
		want        float64
	}{
		{0.2, 1, 1, false, 0.8},   // esempio del prof.: primo task
		{0.2, 1, 2, false, 0.96},  // secondo task
		{0.2, 1, 3, false, 0.992}, // terzo task
		{0.2, 0.5, 1, false, 1 - math.Sqrt(0.2)},
		{0.2, 0.5, 2, false, 0.8},
		{0.2, 1, 1, true, 1}, // ultimo task: nessun margine
		{0, 1, 1, false, 1},  // nessuna variante: greedy
	}
	for _, c := range cases {
		if got := accuracyCorrectionFactor(c.beta, c.gamma, c.n, c.last); math.Abs(got-c.want) > 1e-9 {
			t.Errorf("fattore(beta=%v, gamma=%v, n=%d, ultimo=%v) = %.4f, atteso %.4f", c.beta, c.gamma, c.n, c.last, got, c.want)
		}
	}
}

// simulateChain riproduce la regola di scelta su una catena di task uguali:
// la variante più leggera (accuratezza più bassa) che rispetta la soglia,
// altrimenti l'originale (1.0). Restituisce le accuratezze scelte.
func simulateChain(nTasks int, variants []float64, minAcc float64, corrected bool, beta, gamma float64) []float64 {
	chain := 1.0
	var chosen []float64
	for i := 1; i <= nTasks; i++ {
		factor := 1.0
		if corrected {
			factor = accuracyCorrectionFactor(beta, gamma, i, i == nTasks)
		}
		thr := minAcc / (chain * factor)
		pick := 1.0
		for _, v := range variants {
			if v+accuracyEpsilon >= thr && v < pick {
				pick = v
			}
		}
		chosen = append(chosen, pick)
		chain *= pick
	}
	return chosen
}

func sameChoices(a, b []float64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if math.Abs(a[i]-b[i]) > 1e-9 {
			return false
		}
	}
	return true
}

// Esempio della tesi: varianti da 0,8 e 0,9, soglia 0,72, tre task.
func TestAccuracyGreedyVsCorrected(t *testing.T) {
	variants := []float64{0.8, 0.9}
	greedy := simulateChain(3, variants, 0.72, false, 0, 0)
	if !sameChoices(greedy, []float64{0.8, 0.9, 1}) {
		t.Errorf("greedy: %v, atteso [0.8 0.9 1]", greedy)
	}
	g1 := simulateChain(3, variants, 0.72, true, 0.2, 1)
	if !sameChoices(g1, []float64{0.9, 0.9, 0.9}) {
		t.Errorf("corretto (beta 0.2, gamma 1): %v, atteso [0.9 0.9 0.9]", g1)
	}
	g05 := simulateChain(3, variants, 0.72, true, 0.2, 0.5)
	if !sameChoices(g05, []float64{1, 0.9, 0.8}) {
		t.Errorf("corretto (beta 0.2, gamma 0.5): %v, atteso [1 0.9 0.8]", g05)
	}
	for name, ch := range map[string][]float64{"greedy": greedy, "gamma 1": g1, "gamma 0.5": g05} {
		prod := 1.0
		for _, a := range ch {
			prod *= a
		}
		if prod+accuracyEpsilon < 0.72 {
			t.Errorf("%s: accuratezza finale %.3f sotto la soglia 0.72", name, prod)
		}
	}
}

func TestFunctionTasksLeft(t *testing.T) {
	f := &function.Function{Name: "f"}
	w, err := NewBuilder().AddFunctionTaskWithId(f, "T1").AddFunctionTaskWithId(f, "T2").AddFunctionTaskWithId(f, "T3").Build()
	if err != nil {
		t.Fatal(err)
	}
	p := &Progress{Status: map[TaskId]TaskStatus{}}
	placed := map[TaskId]*elEstimate{"T1": {}, "T2": {}}
	if functionTasksLeft(w, p, "T3", placed, nil, nil) {
		t.Error("T3 è l'ultimo task: non devono restarne altri")
	}
	if !functionTasksLeft(w, p, "T2", map[TaskId]*elEstimate{"T1": {}}, nil, nil) {
		t.Error("dopo T2 resta T3")
	}
}

// Punto 31: una funzione occupa almeno 1 core per il controllo di capacità e
// le prenotazioni, anche se registrata senza --cpu (CPUDemand = 0).
func TestTaskCPUDemand(t *testing.T) {
	for _, c := range []struct{ demand, want float64 }{{0, 1}, {0.5, 1}, {1, 1}, {2, 2}} {
		if got := taskCPUDemand(&function.Function{CPUDemand: c.demand}); got != c.want {
			t.Errorf("taskCPUDemand(CPUDemand=%v) = %v, atteso %v", c.demand, got, c.want)
		}
	}
}

// Test del punto 35 (budget di accuratezza distribuito sui task).

func TestAccuracyBudgetFactor(t *testing.T) {
	cases := []struct {
		minAcc, gamma float64
		n, total      int
		want          float64
	}{
		{0.72, 1, 1, 3, math.Pow(0.72, 2.0/3)},              // soglia del task 1 = 0.72^(1/3)
		{0.72, 1, 2, 3, math.Pow(0.72, 1.0/3)},              // soglia della catena dopo 2 task = 0.72^(2/3)
		{0.72, 1, 3, 3, 1},                                  // ultimo task: vincolo vero
		{0.72, 0.5, 1, 3, math.Pow(0.72, math.Sqrt(2.0/3))}, // γ < 1: più prudente
		{0.72, 1, 4, 3, 1},                                  // n oltre il totale: vincolo vero
		{1, 1, 1, 3, 1},                                     // soglia 1: nessun margine
		{0.72, 1, 1, 0, 1},                                  // totale sconosciuto: greedy
	}
	for _, c := range cases {
		if got := accuracyBudgetFactor(c.minAcc, c.gamma, c.n, c.total); math.Abs(got-c.want) > 1e-9 {
			t.Errorf("budget(soglia=%v, gamma=%v, n=%d, totale=%d) = %.4f, atteso %.4f", c.minAcc, c.gamma, c.n, c.total, got, c.want)
		}
	}
}

// simulateBudgetChain è come simulateChain ma con la strategia budget.
func simulateBudgetChain(nTasks int, variants []float64, minAcc, gamma float64) []float64 {
	chain := 1.0
	var chosen []float64
	for i := 1; i <= nTasks; i++ {
		thr := minAcc / (chain * accuracyBudgetFactor(minAcc, gamma, i, nTasks))
		pick := 1.0
		for _, v := range variants {
			if v+accuracyEpsilon >= thr && v < pick {
				pick = v
			}
		}
		chosen = append(chosen, pick)
		chain *= pick
	}
	return chosen
}

// Stesso esempio di TestAccuracyGreedyVsCorrected: varianti 0,8 e 0,9,
// soglia 0,72, tre task.
func TestAccuracyBudgetChain(t *testing.T) {
	variants := []float64{0.8, 0.9}
	base := simulateBudgetChain(3, variants, 0.72, 1)
	if !sameChoices(base, []float64{0.9, 0.9, 0.9}) {
		t.Errorf("budget (gamma 1): %v, atteso [0.9 0.9 0.9]", base)
	}
	prudent := simulateBudgetChain(3, variants, 0.72, 0.5)
	if !sameChoices(prudent, []float64{1, 0.9, 0.8}) {
		t.Errorf("budget (gamma 0.5): %v, atteso [1 0.9 0.8]", prudent)
	}
	// Su catene di lunghezza diversa il prodotto finale resta sopra soglia.
	for n := 1; n <= 8; n++ {
		for _, g := range []float64{0.5, 1, 2} {
			prod := 1.0
			for _, a := range simulateBudgetChain(n, []float64{0.8, 0.9, 0.95}, 0.6, g) {
				prod *= a
			}
			if prod+accuracyEpsilon < 0.6 {
				t.Errorf("budget n=%d gamma=%v: accuratezza finale %.3f sotto la soglia 0.6", n, g, prod)
			}
		}
	}
}

func TestFunctionTasksTotal(t *testing.T) {
	f := &function.Function{Name: "f"}
	w, err := NewBuilder().AddFunctionTaskWithId(f, "T1").AddFunctionTaskWithId(f, "T2").AddFunctionTaskWithId(f, "T3").Build()
	if err != nil {
		t.Fatal(err)
	}
	p := &Progress{Status: map[TaskId]TaskStatus{}}
	if got := functionTasksTotal(w, p, nil); got != 3 {
		t.Errorf("task totali %d, attesi 3", got)
	}
	p.Status["T2"] = Skipped
	if got := functionTasksTotal(w, p, nil); got != 2 {
		t.Errorf("con T2 scartato: task totali %d, attesi 2", got)
	}
}
