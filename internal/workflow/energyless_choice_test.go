package workflow

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/function"
)

// Test del punto 36 (piano unico con il ramo più probabile), senza etcd né
// nodi. Workflow: X -> Scelta[A1 -> A2 | B1] -> fine.
func choiceTestWorkflow(t *testing.T) (*Workflow, TaskId) {
	f := &function.Function{Name: "f"}
	a, err := NewBuilder().AddFunctionTaskWithId(f, "A1").AddFunctionTaskWithId(f, "A2").Build()
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewBuilder().AddFunctionTaskWithId(f, "B1").Build()
	if err != nil {
		t.Fatal(err)
	}
	w, err := NewBuilder().AddFunctionTaskWithId(f, "X").
		AddChoiceNode(NewConstCondition(true), NewConstCondition(false)).
		NextBranch(a, nil).NextBranch(b, nil).EndChoiceAndBuild()
	if err != nil {
		t.Fatal(err)
	}
	w.Name = "wf-choice-test"
	for id, task := range w.Tasks {
		if _, ok := task.(ConditionalTask); ok {
			return w, id
		}
	}
	t.Fatal("ChoiceTask non trovato")
	return nil, ""
}

func choiceTestPolicy(strategy string) *EnergyLessPolicy {
	p := &EnergyLessPolicy{choice: elChoiceParams{strategy: strategy}}
	p.branchHistory.load("")
	return p
}

func newTestProgress(w *Workflow) *Progress {
	p := &Progress{Status: make(map[TaskId]TaskStatus)}
	for id := range w.Tasks {
		p.Status[id] = Pending
	}
	return p
}

// Senza storico né metriche: distribuzione uniforme, vince il primo ramo
// dichiarato. Con lo storico vince il ramo preso più spesso.
func TestPredictBranch(t *testing.T) {
	w, cid := choiceTestWorkflow(t)
	ct := w.Tasks[cid].(ConditionalTask)
	policy := choiceTestPolicy(choiceStrategyMostProbable)

	pr := policy.predictBranch(w, cid, ct)
	if pr.alt != "A1" || pr.source != branchSourceUniform || pr.prob != 0.5 {
		t.Errorf("senza dati atteso A1 uniforme 0.5, ottenuto %+v", pr)
	}

	policy.branchHistory.record(w, map[TaskId]TaskId{cid: "B1"})
	policy.branchHistory.record(w, map[TaskId]TaskId{cid: "B1"})
	policy.branchHistory.record(w, map[TaskId]TaskId{cid: "A1"})
	pr = policy.predictBranch(w, cid, ct)
	if pr.alt != "B1" || pr.source != branchSourceHistory || pr.prob < 0.66 || pr.prob > 0.67 {
		t.Errorf("con storico atteso B1 (2/3), ottenuto %+v", pr)
	}
}

// Con replan il ChoiceTask non ha successori nel piano; con most-probable ha
// il ramo previsto, registrato in predicted.
func TestPlanSuccessorsFunc(t *testing.T) {
	w, cid := choiceTestWorkflow(t)
	if s := choiceTestPolicy(choiceStrategyReplan).planSuccessorsFunc(w, map[TaskId]elPrediction{})(w.Tasks[cid]); len(s) != 0 {
		t.Errorf("replan: attesi nessun successore, ottenuto %v", s)
	}
	predicted := map[TaskId]elPrediction{}
	succ := choiceTestPolicy(choiceStrategyMostProbable).planSuccessorsFunc(w, predicted)
	if s := succ(w.Tasks[cid]); len(s) != 1 || s[0] != "A1" {
		t.Errorf("most-probable: atteso [A1], ottenuto %v", s)
	}
	if predicted[cid].alt != "A1" {
		t.Errorf("previsione non registrata: %+v", predicted)
	}
	if s := succ(w.Tasks["X"]); len(s) != 1 || s[0] != cid {
		t.Errorf("successore di X: atteso il ChoiceTask, ottenuto %v", s)
	}
}

// I task del solo ramo non previsto sono considerati scartati dal piano.
func TestPresumedSkippedTasks(t *testing.T) {
	w, cid := choiceTestWorkflow(t)
	skipped := presumedSkippedTasks(w, map[TaskId]elPrediction{cid: {alt: "A1"}})
	if !skipped["B1"] || skipped["A1"] || skipped["A2"] || skipped["X"] {
		t.Errorf("atteso solo B1 scartato, ottenuto %v", skipped)
	}
	// N_tot della strategia budget conta solo il percorso previsto: X, A1, A2
	if got := functionTasksTotal(w, newTestProgress(w), skipped); got != 3 {
		t.Errorf("functionTasksTotal sul percorso previsto = %d, atteso 3", got)
	}
}

// Il risultato del task prima del ChoiceTask torna all'origine solo se il
// ramo previsto non ha altri FunctionTask.
func TestIsLastFunctionTaskOnPath(t *testing.T) {
	w, cid := choiceTestWorkflow(t)
	x := w.Tasks["X"].(*FunctionTask)
	policy := choiceTestPolicy(choiceStrategyMostProbable)
	if isLastFunctionTaskOnPath(w, x, policy.planSuccessorsFunc(w, map[TaskId]elPrediction{})) {
		t.Error("dopo X il ramo previsto ha A1: X non è l'ultimo")
	}
	a2 := w.Tasks["A2"].(*FunctionTask)
	if !isLastFunctionTaskOnPath(w, a2, policy.planSuccessorsFunc(w, map[TaskId]elPrediction{})) {
		t.Error("A2 è l'ultimo task del ramo previsto")
	}
	// ramo previsto senza FunctionTask (solo un Pass)
	f := &function.Function{Name: "f"}
	pass, _ := NewBuilder().AddPassNodeWithId("", "P").Build()
	b, _ := NewBuilder().AddFunctionTaskWithId(f, "B1").Build()
	w2, err := NewBuilder().AddFunctionTaskWithId(f, "X").
		AddChoiceNode(NewConstCondition(true), NewConstCondition(false)).
		NextBranch(pass, nil).NextBranch(b, nil).EndChoiceAndBuild()
	if err != nil {
		t.Fatal(err)
	}
	if !isLastFunctionTaskOnPath(w2, w2.Tasks["X"].(*FunctionTask), policy.planSuccessorsFunc(w2, map[TaskId]elPrediction{})) {
		t.Error("ramo previsto senza FunctionTask: X deve riportare il risultato all'origine")
	}
	_ = cid
}

// Previsione giusta: niente da togliere. Previsione sbagliata: si tolgono dal
// piano i task a valle del ChoiceTask e si rilasciano solo le loro
// prenotazioni.
func TestDropMispredicted(t *testing.T) {
	w, cid := choiceTestWorkflow(t)
	policy := choiceTestPolicy(choiceStrategyMostProbable)
	r := &Request{Id: "rq1", W: w}
	node := elCandidate{key: "N1"}
	placement := map[TaskId]*elEstimate{"X": {candidate: node}, "A1": {candidate: node}, "A2": {candidate: node}}
	visited := map[TaskId]bool{"X": true, cid: true, "A1": true, "A2": true}
	extras := newPlanExtras()
	extras.predicted[cid] = elPrediction{alt: "A1", prob: 0.5, source: branchSourceUniform}
	extras.choiceNode[cid] = "N1"
	now := time.Now()
	for _, tid := range []TaskId{"X", "A1", "A2"} {
		policy.reservations = append(policy.reservations, elReservation{requestId: "rq1", task: tid, node: "N1", start: now, end: now.Add(time.Second)})
	}
	policy.reservations = append(policy.reservations, elReservation{requestId: "rq2", task: "A1", node: "N1", start: now, end: now.Add(time.Second)})

	// ramo previsto preso
	p := newTestProgress(w)
	p.Status["X"], p.Status[cid], p.Status["B1"] = Executed, Executed, Skipped
	_, _, _, wrong := policy.dropMispredicted(r, p, placement, visited, extras)
	if len(wrong) != 0 {
		t.Fatalf("previsione giusta segnalata come sbagliata: %v", wrong)
	}

	// ramo non previsto preso
	p = newTestProgress(w)
	p.Status["X"], p.Status[cid], p.Status["A1"], p.Status["A2"] = Executed, Executed, Skipped, Skipped
	np, nv, ne, wrong := policy.dropMispredicted(r, p, placement, visited, extras)
	if len(wrong) != 1 || wrong[0] != cid {
		t.Fatalf("attesa una previsione sbagliata, ottenuto %v", wrong)
	}
	if _, ok := np["A1"]; ok || len(np) != 1 || np["X"] == nil {
		t.Errorf("nel piano deve restare solo X, ottenuto %v", np)
	}
	if nv["A1"] || nv["A2"] || !nv["X"] || !nv[cid] {
		t.Errorf("visitati attesi X e il ChoiceTask, ottenuto %v", nv)
	}
	if !ne.missed[cid] || len(ne.predicted) != 0 {
		t.Errorf("extras non aggiornati: %+v", ne)
	}
	if len(placement) != 3 || len(extras.predicted) != 1 {
		t.Error("le mappe in cache non devono essere modificate")
	}
	if len(policy.reservations) != 2 {
		t.Fatalf("attese 2 prenotazioni (X di rq1 e A1 di rq2), ottenute %d", len(policy.reservations))
	}
	for _, res := range policy.reservations {
		if res.requestId == "rq1" && res.task != "X" {
			t.Errorf("prenotazione non rilasciata: %+v", res)
		}
	}
	// il primo task del ramo preso è ora da ripianificare
	p.ReadyToExecute = []TaskId{"B1"}
	if fresh := unvisitedReadyTasks(p, nv); len(fresh) != 1 || fresh[0] != "B1" {
		t.Errorf("atteso B1 da ripianificare, ottenuto %v", fresh)
	}
}

// Previsione sbagliata: le varianti scelte per i task a valle del ChoiceTask
// non valgono più (il join si ripianifica e può ricevere la funzione
// originale); quelle dei task già eseguiti restano. Workflow:
// X -> Scelta[A1 -> A2 | B1 -> A2], con A2 join dei due rami.
func TestDropMispredictedVariants(t *testing.T) {
	w, cid := choiceTestWorkflow(t)
	if err := w.Tasks["B1"].(*FunctionTask).SetNext(w.Tasks["A2"]); err != nil {
		t.Fatal(err)
	}
	policy := choiceTestPolicy(choiceStrategyMostProbable)
	placement := map[TaskId]*elEstimate{"X": {}, "A1": {}, "A2": {}}
	visited := map[TaskId]bool{"X": true, cid: true, "A1": true, "A2": true}
	extras := newPlanExtras()
	extras.predicted[cid] = elPrediction{alt: "A1", prob: 0.5, source: branchSourceUniform}
	r := &Request{Id: "rq1", W: w, Variants: map[TaskId]string{"X": "f_v", "A1": "f_v", "A2": "f_v"}}

	// ramo previsto preso: le varianti non cambiano
	p := newTestProgress(w)
	p.Status["X"], p.Status[cid], p.Status["B1"] = Executed, Executed, Skipped
	policy.dropMispredicted(r, p, placement, visited, extras)
	if len(r.Variants) != 3 {
		t.Fatalf("previsione giusta: varianti modificate, ottenuto %v", r.Variants)
	}

	// ramo non previsto preso: resta solo la variante di X, già eseguito
	p = newTestProgress(w)
	p.Status["X"], p.Status[cid], p.Status["A1"] = Executed, Executed, Skipped
	_, _, _, wrong := policy.dropMispredicted(r, p, placement, visited, extras)
	if len(wrong) != 1 {
		t.Fatalf("attesa una previsione sbagliata, ottenuto %v", wrong)
	}
	if len(r.Variants) != 1 || r.Variants["X"] != "f_v" {
		t.Errorf("attesa solo la variante di X, ottenuto %v", r.Variants)
	}
}

// Il ramo preso si ricava dallo stato finale della richiesta.
func TestTakenBranches(t *testing.T) {
	w, cid := choiceTestWorkflow(t)
	p := newTestProgress(w)
	p.Status["X"], p.Status[cid], p.Status["A1"], p.Status["A2"], p.Status["B1"] = Executed, Executed, Skipped, Skipped, Executed
	taken := takenBranches(w, p)
	if taken[cid] != "B1" || len(taken) != 1 {
		t.Errorf("atteso B1, ottenuto %v", taken)
	}
	// ChoiceTask non eseguito: nessun ramo
	if len(takenBranches(w, newTestProgress(w))) != 0 {
		t.Error("ChoiceTask non eseguito: nessun ramo atteso")
	}
}

// Lo storico salvato su file viene riletto (profilo che sopravvive ai
// riavvii).
func TestBranchHistoryFile(t *testing.T) {
	w, cid := choiceTestWorkflow(t)
	file := filepath.Join(t.TempDir(), "storico", "rami.json")
	var h elBranchHistory
	h.load(file)
	h.record(w, map[TaskId]TaskId{cid: "B1"})
	h.record(w, map[TaskId]TaskId{cid: "A1"})
	h.record(w, map[TaskId]TaskId{cid: "B1"})

	var h2 elBranchHistory
	h2.load(file)
	probs := h2.probabilities(w, cid, []TaskId{"A1", "B1"})
	if len(probs) != 2 || probs[0] > 0.34 || probs[1] < 0.66 {
		t.Errorf("probabilità rilette %v, attese [1/3 2/3]", probs)
	}
	altro := *w
	altro.Name = "altro"
	if h2.probabilities(&altro, cid, []TaskId{"A1", "B1"}) != nil {
		t.Error("un altro workflow non deve avere storico")
	}
}

// La chiave dello storico non dipende dall'ID casuale del ChoiceTask: un
// workflow identico ricostruito (nuovi ID) ritrova lo stesso storico.
func TestChoiceHistoryKeyStable(t *testing.T) {
	w1, c1 := choiceTestWorkflow(t)
	w2, c2 := choiceTestWorkflow(t)
	if c1 == c2 {
		t.Skip("ID del ChoiceTask uguali: il builder non genera ID casuali")
	}
	k1, k2 := choiceHistoryKey(w1, c1), choiceHistoryKey(w2, c2)
	if k1 != k2 {
		t.Fatalf("chiavi diverse per lo stesso workflow: %q, %q", k1, k2)
	}
	if k1 != "wf-choice-test|X|A1,B1" {
		t.Errorf("chiave inattesa %q", k1)
	}
	var h elBranchHistory
	h.load("")
	h.record(w1, map[TaskId]TaskId{c1: "B1"})
	if p := h.probabilities(w2, c2, []TaskId{"A1", "B1"}); len(p) != 2 || p[1] != 1 {
		t.Errorf("storico non ritrovato dopo la ricostruzione: %v", p)
	}
	// ramo che inizia con un task strutturale: si usa il tipo e il task dopo
	f := &function.Function{Name: "f"}
	pass, _ := NewBuilder().AddPassNodeWithId("", "P").AddFunctionTaskWithId(f, "Dopo").Build()
	b, _ := NewBuilder().AddFunctionTaskWithId(f, "B1").Build()
	w3, err := NewBuilder().AddFunctionTaskWithId(f, "X").
		AddChoiceNode(NewConstCondition(true), NewConstCondition(false)).
		NextBranch(pass, nil).NextBranch(b, nil).EndChoiceAndBuild()
	if err != nil {
		t.Fatal(err)
	}
	w3.Name = "w3"
	for id, task := range w3.Tasks {
		if _, ok := task.(ConditionalTask); ok {
			t.Logf("chiave con ramo strutturale: %s", choiceHistoryKey(w3, id))
		}
	}
}

// Il ChoiceTask assegnato a un nodo remoto entra nel piano inviato a quel
// nodo, insieme ai task del ramo previsto.
func TestDecisionsIncludeChoice(t *testing.T) {
	w, cid := choiceTestWorkflow(t)
	policy := choiceTestPolicy(choiceStrategyMostProbable)
	node := elCandidate{key: "N1", apiURL: "http://n1"}
	placement := map[TaskId]*elEstimate{"X": {candidate: node}, "A1": {candidate: node}, "A2": {candidate: node}}
	p := newTestProgress(w)
	p.ReadyToExecute = []TaskId{"X"}
	dec := policy.computeDecisionsFromPlacement(p, placement, nil, map[TaskId]string{cid: "N1"})
	if len(dec) != 1 || !dec[0].Offload {
		t.Fatalf("attesa una decisione di offload, ottenuto %+v", dec)
	}
	plan := dec[0].OffloadingPlan.ToExecute
	found := false
	for _, tid := range plan {
		if tid == cid {
			found = true
		}
	}
	if !found || len(plan) != 4 {
		t.Errorf("piano inviato %v: attesi X, A1, A2 e il ChoiceTask", plan)
	}
	// la strategia replan non segue il nodo: il ChoiceTask fa uscire l'output
	if !exitsToOrigin(w, "X", false) || exitsToOrigin(w, "X", true) {
		t.Error("exitsToOrigin di X: atteso true con replan, false con il piano unico")
	}
}
