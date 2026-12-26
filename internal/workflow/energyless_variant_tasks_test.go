package workflow

import (
	"math"
	"testing"

	"github.com/serverledge-faas/serverledge/internal/function"
)

// [punto 39] Il fattore correttivo conta solo i task con varianti.

// workflow a catena di 7 task come car-detection: solo T2 (detect) ha varianti.
func sevenTaskChain(t *testing.T) *Workflow {
	t.Helper()
	plain := &function.Function{Name: "plain"}
	detect := &function.Function{Name: "detect"}
	w, err := NewBuilder().
		AddFunctionTaskWithId(plain, "T1").
		AddFunctionTaskWithId(detect, "T2").
		AddFunctionTaskWithId(plain, "T3").
		AddFunctionTaskWithId(plain, "T4").
		AddFunctionTaskWithId(plain, "T5").
		AddFunctionTaskWithId(plain, "T6").
		AddFunctionTaskWithId(plain, "T7").
		Build()
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func onlyDetect(name string) bool { return name == "detect" }

func TestVariantTasksTotal(t *testing.T) {
	w := sevenTaskChain(t)
	p := &Progress{Status: map[TaskId]TaskStatus{}}
	if got := variantTasksTotal(w, p, nil, onlyDetect); got != 1 {
		t.Errorf("task con varianti %d, atteso 1", got)
	}
	if got := variantTasksTotal(w, p, map[TaskId]bool{"T2": true}, onlyDetect); got != 0 {
		t.Errorf("con T2 escluso: %d, atteso 0", got)
	}
	p.Status["T2"] = Skipped
	if got := variantTasksTotal(w, p, nil, onlyDetect); got != 0 {
		t.Errorf("con T2 scartato: %d, atteso 0", got)
	}
}

func TestVariantTasksLeft(t *testing.T) {
	w := sevenTaskChain(t)
	p := &Progress{Status: map[TaskId]TaskStatus{}}
	// T2 è l'unico task con varianti: quando si piazza è anche l'ultimo
	if variantTasksLeft(w, p, "T2", map[TaskId]*elEstimate{"T1": {}}, nil, nil, onlyDetect) {
		t.Error("dopo T2 non restano task con varianti")
	}
	// prima di T2 (piazzando T1) resta T2
	if !variantTasksLeft(w, p, "T1", nil, nil, nil, onlyDetect) {
		t.Error("piazzando T1 resta T2 con varianti")
	}
}

// Con N_tot = 1 il vincolo del task con varianti coincide con la soglia:
// MobileNet (0.75) è ammesso per soglie fino a 0.75. Con N_tot = 7 (prima del
// punto 39) e n = 2 la soglia del task era soglia^(2/7).
func TestBudgetOnlyVariantTasks(t *testing.T) {
	for _, minAcc := range []float64{0.7, 0.5, 0.75} {
		thr := minAcc / accuracyBudgetFactor(minAcc, 1, 1, 1)
		if math.Abs(thr-minAcc) > 1e-9 || 0.75+accuracyEpsilon < thr {
			t.Errorf("soglia %.2f, N_tot=1: soglia del task %.3f, attesa %.2f (MobileNet ammesso)", minAcc, thr, minAcc)
		}
		old := minAcc / accuracyBudgetFactor(minAcc, 1, 2, 7)
		if old <= 0.75 {
			t.Errorf("soglia %.2f, N_tot=7, n=2: soglia del task %.3f, attesa sopra 0.75", minAcc, old)
		}
	}
}
