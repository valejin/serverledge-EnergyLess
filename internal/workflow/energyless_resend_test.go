package workflow

import (
	"slices"
	"testing"

	"github.com/serverledge-faas/serverledge/internal/function"
)

// Dati rispediti (correzione del 26/12): al secondo offload verso lo stesso
// nodo il piano non deve contenere i task già eseguiti o scartati, altrimenti
// il motore (prepareOffloadData) ne rispedisce gli input. I task futuri
// restano nel piano (visione totale, punto 11). Workflow:
// Resize -> Fork[Detect | DayNight] -> Report, tutto sul nodo N1.
func TestPlanExcludesExecutedTasks(t *testing.T) {
	f := &function.Function{Name: "f"}
	b1, err := NewBuilder().AddFunctionTaskWithId(f, "Detect").Build()
	if err != nil {
		t.Fatal(err)
	}
	b2, err := NewBuilder().AddFunctionTaskWithId(f, "DayNight").Build()
	if err != nil {
		t.Fatal(err)
	}
	w, err := NewBuilder().AddFunctionTaskWithId(f, "Resize").
		AddParallelNode([]*Workflow{b1, b2}, "Fork").
		AddFunctionTaskWithId(f, "Report").Build()
	if err != nil {
		t.Fatal(err)
	}
	policy := &EnergyLessPolicy{}
	n1 := elCandidate{key: "N1", apiURL: "http://n1"}
	placement := map[TaskId]*elEstimate{
		"Resize": {candidate: n1}, "Detect": {candidate: n1}, "DayNight": {candidate: n1}, "Report": {candidate: n1},
	}
	image := &TaskData{Data: map[string]interface{}{"img": "originale"}}
	resized := &TaskData{Data: map[string]interface{}{"img": "ridimensionata"}}

	// primo offload: tutti i task sono da eseguire, serve l'immagine originale
	p := newTestProgress(w)
	p.Status[w.Start.Id] = Executed
	p.ReadyToExecute = []TaskId{"Resize"}
	dec := policy.computeDecisionsFromPlacement(p, placement, nil, nil)
	if len(dec) != 1 || !slices.Equal(dec[0].ToExecute, []TaskId{"DayNight", "Detect", "Report", "Resize"}) {
		t.Fatalf("primo offload: attesi tutti i task, ottenuto %+v", dec)
	}
	data := w.prepareOffloadData(dec[0], *p, map[TaskId]*TaskData{w.Start.Id: image})
	if _, sent := data[w.Start.Id]; !sent {
		t.Error("primo offload: manca l'immagine originale")
	}

	// secondo offload: Resize e' gia' stato eseguito
	p.Status["Resize"], p.Status["Fork"] = Executed, Executed
	p.ReadyToExecute = []TaskId{"Detect", "DayNight"}
	dec = policy.computeDecisionsFromPlacement(p, placement, nil, nil)
	if len(dec) != 1 || !slices.Equal(dec[0].ToExecute, []TaskId{"DayNight", "Detect", "Report"}) {
		t.Fatalf("secondo offload: attesi solo i task da eseguire, ottenuto %+v", dec)
	}
	data = w.prepareOffloadData(dec[0], *p, map[TaskId]*TaskData{w.Start.Id: image, "Resize": resized, "Fork": resized})
	if _, sent := data[w.Start.Id]; sent {
		t.Error("secondo offload: l'immagine originale viene rispedita")
	}
	if _, sent := data["Fork"]; !sent || len(data) != 1 {
		t.Errorf("secondo offload: atteso solo l'output del Fork, ottenuto %v", data)
	}

	// un task scartato da un ChoiceTask non va inviato
	p.Status["Detect"] = Skipped
	p.ReadyToExecute = []TaskId{"DayNight"}
	dec = policy.computeDecisionsFromPlacement(p, placement, nil, nil)
	if len(dec) != 1 || !slices.Equal(dec[0].ToExecute, []TaskId{"DayNight", "Report"}) {
		t.Errorf("task scartato ancora nel piano: %+v", dec)
	}
}
