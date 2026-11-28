package workflow

import (
	"math"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/function"
)

// Test del punto 29 (attesa dei segmenti remoti) su retimePlan, senza etcd né
// nodi: workflow Euler1 -> Fork[RamoX -> Scelta -> RamoY | RamoW1 -> RamoW2 ->
// RamoW3] -> Join, con un task strutturale (Pass) al posto del ChoiceTask
// perché gira sull'origine allo stesso modo. Tempi presi dai test reali del
// 25/11.
func segmentsTestWorkflow(t *testing.T) (*Workflow, []TaskId, map[TaskId]bool) {
	f := &function.Function{Name: "f"}
	bx, err := NewBuilder().AddFunctionTaskWithId(f, "RamoX").AddPassNodeWithId("", "Scelta").AddFunctionTaskWithId(f, "RamoY").Build()
	if err != nil {
		t.Fatal(err)
	}
	bw, err := NewBuilder().AddFunctionTaskWithId(f, "RamoW1").AddFunctionTaskWithId(f, "RamoW2").AddFunctionTaskWithId(f, "RamoW3").Build()
	if err != nil {
		t.Fatal(err)
	}
	w, err := NewBuilder().AddFunctionTaskWithId(f, "Euler1").AddParallelNode([]*Workflow{bx, bw}, "Fork").AddFunctionTaskWithId(f, "Join").Build()
	if err != nil {
		t.Fatal(err)
	}
	// ordine topologico, come la visita di buildPlan
	visited := map[TaskId]bool{}
	pending := map[TaskId]int{}
	for _, task := range w.Tasks {
		for _, s := range planSuccessors(task) {
			pending[s]++
		}
	}
	var order []TaskId
	queue := []TaskId{w.Start.Id}
	for len(queue) > 0 {
		c := queue[0]
		queue = queue[1:]
		visited[c] = true
		order = append(order, c)
		for _, s := range planSuccessors(w.Tasks[c]) {
			if pending[s]--; pending[s] == 0 {
				queue = append(queue, s)
			}
		}
	}
	return w, order, visited
}

func segmentsTestPlacement() map[TaskId]*elEstimate {
	sec := func(f float64) time.Duration { return time.Duration(f * float64(time.Second)) }
	return map[TaskId]*elEstimate{
		"Euler1": {completionTime: sec(5)},
		"RamoX":  {completionTime: sec(5)},
		"RamoY":  {completionTime: sec(5)},
		"RamoW1": {completionTime: sec(5)},
		"RamoW2": {completionTime: sec(4.5)},
		"RamoW3": {completionTime: sec(5.4)},
		"Join":   {completionTime: sec(4.5)},
	}
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-6 }

// Entrambi i rami sullo stesso nodo nello stesso segmento: la Scelta aspetta
// la fine del ramo W (19,9 s) invece della fine di RamoX (10 s).
func TestRetimeSameSegment(t *testing.T) {
	w, order, visited := segmentsTestWorkflow(t)
	segOf := map[TaskId]int{"Euler1": 0, "RamoW1": 1, "RamoX": 1, "RamoW2": 1, "RamoW3": 1, "RamoY": 2, "Join": 3}
	joined := map[TaskId]bool{"RamoW2": true, "RamoW3": true}
	start, end, _, segEnd := retimePlan(w, order, visited, map[TaskId]float64{}, segmentsTestPlacement(), segOf, joined, 4)
	if !near(start["Scelta"], 19.9) {
		t.Errorf("Scelta: inizio %.2f, atteso 19.90 (fine del segmento)", start["Scelta"])
	}
	if !near(end["Join"], 29.4) {
		t.Errorf("Join: fine %.2f, attesa 29.40", end["Join"])
	}
	if !near(segEnd[1], 19.9) {
		t.Errorf("segmento dei rami: fine %.2f, attesa 19.90", segEnd[1])
	}
}

// Ramo W sull'origine: la Scelta parte alla fine di RamoX e RamoY gira in
// parallelo al ramo W; il Join parte alla fine del ramo più lento.
func TestRetimeSeparateNodes(t *testing.T) {
	w, order, visited := segmentsTestWorkflow(t)
	segOf := map[TaskId]int{"Euler1": 0, "RamoX": 1, "RamoY": 2, "Join": 3}
	start, end, _, _ := retimePlan(w, order, visited, map[TaskId]float64{}, segmentsTestPlacement(), segOf, map[TaskId]bool{}, 4)
	if !near(start["Scelta"], 10) {
		t.Errorf("Scelta: inizio %.2f, atteso 10.00", start["Scelta"])
	}
	if !near(start["Join"], 19.9) || !near(end["Join"], 24.4) {
		t.Errorf("Join: %.2f-%.2f, atteso 19.90-24.40", start["Join"], end["Join"])
	}
}

func TestExitsToOrigin(t *testing.T) {
	w, _, _ := segmentsTestWorkflow(t)
	for tid, want := range map[TaskId]bool{"Euler1": true, "RamoX": true, "RamoW1": false, "RamoW3": false, "Join": true} {
		if got := exitsToOrigin(w, tid); got != want {
			t.Errorf("exitsToOrigin(%s) = %v, atteso %v", tid, got, want)
		}
	}
}
