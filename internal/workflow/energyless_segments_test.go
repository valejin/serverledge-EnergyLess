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
		if got := exitsToOrigin(w, tid, false); got != want {
			t.Errorf("exitsToOrigin(%s) = %v, atteso %v", tid, got, want)
		}
	}
}

// Punto 32: il task prima di un ChoiceTask (anche attraverso un Pass) deve
// riportare l'output all'origine; un task prima di un altro FunctionTask o di
// un fork no.
func TestFeedsChoiceTask(t *testing.T) {
	f := &function.Function{Name: "f"}
	branch, err := NewBuilder().AddFunctionTaskWithId(f, "Y").Build()
	if err != nil {
		t.Fatal(err)
	}
	w, err := NewBuilder().AddFunctionTaskWithId(f, "X0").AddFunctionTaskWithId(f, "X").AddPassNodeWithId("", "P").
		AddChoiceNode(NewConstCondition(true), NewConstCondition(false)).
		NextBranch(branch, nil).EndNextBranch().EndChoiceAndBuild()
	if err != nil {
		t.Fatal(err)
	}
	cases := map[TaskId]bool{"X0": false, "X": true, "Y": false}
	for tid, want := range cases {
		ft, ok := w.Tasks[tid].(*FunctionTask)
		if !ok {
			t.Fatalf("task %s non trovato", tid)
		}
		if got := feedsChoiceTask(w, ft); got != want {
			t.Errorf("feedsChoiceTask(%s) = %v, atteso %v", tid, got, want)
		}
	}
	// nel workflow con fork il task prima del ParallelTask non riporta da sé
	wf, _, _ := segmentsTestWorkflow(t)
	if feedsChoiceTask(wf, wf.Tasks["Euler1"].(*FunctionTask)) {
		t.Error("Euler1 precede un fork, non un ChoiceTask")
	}
}

// planOrderForTest riproduce la visita di buildPlan (punto 33): un task entra
// nella coda per rank quando tutti i suoi predecessori sono stati estratti.
func planOrderForTest(w *Workflow, own map[TaskId]float64) []TaskId {
	pending := map[TaskId]int{}
	for _, task := range w.Tasks {
		for _, s := range planSuccessors(task) {
			pending[s]++
		}
	}
	// rank di tutti i task raggiungibili, calcolati all'inizio (righe 6-12)
	reached := map[TaskId]bool{}
	toVisit := []TaskId{w.Start.Id}
	for len(toVisit) > 0 {
		t := toVisit[0]
		toVisit = toVisit[1:]
		if reached[t] {
			continue
		}
		reached[t] = true
		toVisit = append(toVisit, planSuccessors(w.Tasks[t])...)
	}
	rank := computePlanRanks(w, reached, func(tid TaskId) float64 { return own[tid] }, nil, nil)
	q := newRankQueue(rank)
	q.push(w.Start.Id)
	var order []TaskId
	for q.len() > 0 {
		tid := q.pop()
		if _, isFunc := w.Tasks[tid].(*FunctionTask); isFunc {
			order = append(order, tid)
		}
		for _, s := range planSuccessors(w.Tasks[tid]) {
			if pending[s]--; pending[s] == 0 {
				q.push(s)
			}
		}
	}
	return order
}

func sameOrder(a, b []TaskId) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Il ramo con rank più alto si pianifica per primo, anche se in GetBranches()
// viene dopo; l'ordine topologico resta rispettato (il Join per ultimo).
func TestRankQueueOrder(t *testing.T) {
	w, _, _ := segmentsTestWorkflow(t)
	// rami: RamoX (primo in GetBranches) e RamoW1; RamoW1 più lungo
	own := map[TaskId]float64{"Euler1": 5, "RamoX": 5, "RamoY": 5, "RamoW1": 6, "RamoW2": 4.5, "RamoW3": 5.4, "Join": 4.5}
	got := planOrderForTest(w, own)
	want := []TaskId{"Euler1", "RamoW1", "RamoW2", "RamoW3", "RamoX", "RamoY", "Join"}
	if !sameOrder(got, want) {
		t.Errorf("ordine %v, atteso %v", got, want)
	}
	// a pari rank vale l'ordine di ingresso (quello di GetBranches)
	own["RamoW1"] = 5
	got = planOrderForTest(w, own)
	if got[1] != "RamoX" {
		t.Errorf("a pari rank il primo ramo deve essere RamoX, ordine %v", got)
	}
	// il Join è sempre l'ultimo: dipende da entrambi i rami
	if got[len(got)-1] != "Join" {
		t.Errorf("il Join deve essere pianificato per ultimo, ordine %v", got)
	}
}

// Punto 33: i rank si calcolano per tutti i task raggiungibili; un task
// strutturale passa il rank dei predecessori, il Join prende il massimo dei
// rami, e un predecessore di un piano precedente contribuisce con il suo rank.
func TestComputePlanRanks(t *testing.T) {
	w, _, _ := segmentsTestWorkflow(t)
	reached := map[TaskId]bool{}
	for tid := range w.Tasks {
		reached[tid] = true
	}
	own := map[TaskId]float64{"Euler1": 5, "RamoX": 5, "RamoY": 5, "RamoW1": 6, "RamoW2": 4.5, "RamoW3": 5.4, "Join": 4.5}
	rank := computePlanRanks(w, reached, func(tid TaskId) float64 { return own[tid] }, nil, nil)
	checks := map[TaskId]float64{
		"Euler1": 5,
		"RamoX":  10,   // 5 + Euler1 (attraverso il Fork)
		"Scelta": 10,   // strutturale: passa il rank di RamoX
		"RamoY":  15,   // 5 + Scelta
		"RamoW3": 20.9, // 5 + 6 + 4.5 + 5.4
		"Join":   25.4, // 4.5 + max(RamoY 15, RamoW3 20.9)
	}
	for tid, want := range checks {
		if !near(rank[tid], want) {
			t.Errorf("rank(%s) = %.2f, atteso %.2f", tid, rank[tid], want)
		}
	}
	// ripianificazione: RamoY raggiunto da solo, il suo predecessore (Scelta)
	// è di un piano precedente con rank 10
	only := map[TaskId]bool{"RamoY": true}
	r2 := computePlanRanks(w, only, func(tid TaskId) float64 { return own[tid] }, func(TaskId) float64 { return 10 }, nil)
	if !near(r2["RamoY"], 15) {
		t.Errorf("rank di RamoY in ripianificazione = %.2f, atteso 15", r2["RamoY"])
	}
}

// Punto 34: la capacità si controlla sull'intero intervallo del task, non solo
// all'istante di inizio.
func TestReservationPeak(t *testing.T) {
	t0 := time.Unix(1000, 0)
	at := func(s float64) time.Time { return t0.Add(time.Duration(s * float64(time.Second))) }
	res := []elReservation{
		{node: "B", start: at(10), end: at(20), memMB: 100, cpu: 1},
		{node: "B", start: at(15), end: at(25), memMB: 100, cpu: 1},
		{node: "A", start: at(0), end: at(30), memMB: 600, cpu: 1}, // altro nodo: non conta
	}
	cases := []struct {
		from, to float64
		cpu      float64
		why      string
	}{
		{5, 15, 1, "la prenotazione che inizia a 10 cade dentro l'intervallo (all'inizio, a 5, B era libero)"},
		{12, 18, 2, "a 15 le due prenotazioni si sovrappongono"},
		{20, 25, 1, "a 20 la prima è finita"},
		{0, 10, 0, "intervalli semiaperti: un task che finisce a 10 non vede la prenotazione che inizia a 10"},
		{25, 30, 0, "entrambe finite"},
	}
	for _, c := range cases {
		_, cpu := reservationPeak(res, "B", at(c.from), at(c.to))
		if !near(cpu, c.cpu) {
			t.Errorf("[%v, %v): CPU prenotata %.0f, attesa %.0f (%s)", c.from, c.to, cpu, c.cpu, c.why)
		}
	}
	if mem, _ := reservationPeak(res, "B", at(12), at(18)); !near(mem, 200) {
		t.Errorf("[12, 18): memoria prenotata %.0f MB, attesa 200", mem)
	}
}
