package workflow

// ---------------------------------------------------------------------
// [NUOVO 12/12, punto 36 — deciso nel ricevimento del 07/12 con i proff.
// Cardellini e Russo Russo] Piano unico guidato dalle probabilità dei rami.
//
// Prima (punto 27, strategia "replan") la visita del piano si fermava al
// ChoiceTask: il ChoiceTask girava sull'origine (il task prima di lui
// riportava lì il risultato, punto 32) e il ramo scelto veniva pianificato
// solo dopo, a runtime.
//
// Ora (strategia "most-probable", default) il piano è uno solo e attraversa
// i ChoiceTask:
//  1. per ogni ChoiceTask si stimano a priori le probabilità dei rami (vedi
//     branchProbabilities: storico delle richieste di questo nodo, salvato
//     su file; poi Prometheus; poi uniforme) e si pianifica SOLO il ramo più
//     probabile, come se fosse un task unario;
//  2. il ChoiceTask segue il nodo del suo predecessore: se il predecessore
//     gira su un nodo remoto, il ChoiceTask entra nel suo segmento (piano
//     inviato a quel nodo). Se il ramo previsto continua sullo stesso nodo,
//     il nodo remoto prosegue senza tornare all'origine;
//  3. se a runtime il ChoiceTask prende un altro ramo, il primo task di
//     quel ramo non è nel piano: il nodo remoto restituisce il controllo
//     all'origine (comportamento del motore), l'origine toglie dal piano la
//     parte a valle del ChoiceTask, rilascia le prenotazioni di quei task e
//     ripianifica la parte rimanente da lì (stesso percorso del punto 27).
//
// La strategia "replan" resta disponibile (choice.strategy nel file della
// policy) per gli esperimenti di confronto.
// ---------------------------------------------------------------------

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/serverledge-faas/serverledge/internal/metrics"
)

// Strategie per i ChoiceTask (punto 36).
const (
	choiceStrategyMostProbable = "most-probable"
	choiceStrategyReplan       = "replan"
)

// Sorgenti delle probabilità dei rami, per i log.
const (
	branchSourceHistory    = "storico"
	branchSourcePrometheus = "prometheus"
	branchSourceUniform    = "uniforme"
)

// elChoiceParams sono i parametri della gestione dei ChoiceTask.
type elChoiceParams struct {
	strategy    string // most-probable | replan
	historyFile string // file JSON dello storico dei rami; "" = solo in memoria
}

// elPrediction è il ramo previsto per un ChoiceTask in un piano.
type elPrediction struct {
	alt    TaskId  // primo task del ramo previsto
	prob   float64 // probabilità stimata del ramo
	source string  // storico | prometheus | uniforme
}

// elPlanExtras sono le informazioni del piano oltre al placement dei
// FunctionTask (punto 36).
type elPlanExtras struct {
	// predicted: ramo previsto per ogni ChoiceTask attraversato dal piano.
	predicted map[TaskId]elPrediction
	// choiceNode: ChoiceTask che girano su un nodo remoto (chiave del nodo),
	// dentro il segmento del predecessore.
	choiceNode map[TaskId]string
	// missed: ChoiceTask che a runtime hanno preso un ramo diverso da quello
	// previsto (per il consuntivo della richiesta).
	missed map[TaskId]bool
}

func newPlanExtras() elPlanExtras {
	return elPlanExtras{
		predicted:  make(map[TaskId]elPrediction),
		choiceNode: make(map[TaskId]string),
		missed:     make(map[TaskId]bool),
	}
}

// clone restituisce una copia indipendente (le mappe in cache non si
// modificano sul posto).
func (e elPlanExtras) clone() elPlanExtras {
	c := newPlanExtras()
	for k, v := range e.predicted {
		c.predicted[k] = v
	}
	for k, v := range e.choiceNode {
		c.choiceNode[k] = v
	}
	for k, v := range e.missed {
		c.missed[k] = v
	}
	return c
}

// mergeExtras aggiunge le informazioni di una ripianificazione senza
// sostituire quelle esistenti (come mergePlans).
func mergeExtras(base, added elPlanExtras) elPlanExtras {
	m := base.clone()
	for k, v := range added.predicted {
		if _, ok := m.predicted[k]; !ok {
			m.predicted[k] = v
		}
	}
	for k, v := range added.choiceNode {
		if _, ok := m.choiceNode[k]; !ok {
			m.choiceNode[k] = v
		}
	}
	for k, v := range added.missed {
		m.missed[k] = v
	}
	return m
}

func (policy *EnergyLessPolicy) predictChoices() bool {
	return policy.choice.strategy != choiceStrategyReplan
}

// planSuccessorsFunc restituisce la funzione dei successori usata dalla
// visita del piano. Con "replan" è planSuccessors (nessun successore dopo
// un ChoiceTask). Con "most-probable" il successore di un ChoiceTask è il
// primo task del ramo più probabile; la previsione si calcola una volta per
// piano e si registra in predicted.
func (policy *EnergyLessPolicy) planSuccessorsFunc(w *Workflow, predicted map[TaskId]elPrediction) func(Task) []TaskId {
	if !policy.predictChoices() {
		return planSuccessors
	}
	return func(t Task) []TaskId {
		ct, isCond := t.(ConditionalTask)
		if !isCond {
			return planSuccessors(t)
		}
		id := t.GetId()
		pr, ok := predicted[id]
		if !ok {
			pr = policy.predictBranch(w, id, ct)
			predicted[id] = pr
		}
		if pr.alt == "" {
			return nil
		}
		return []TaskId{pr.alt}
	}
}

// predictBranch sceglie il ramo più probabile del ChoiceTask. A parità di
// probabilità (per esempio senza dati, distribuzione uniforme) vince il primo
// ramo nell'ordine di dichiarazione del workflow: scelta deterministica.
func (policy *EnergyLessPolicy) predictBranch(w *Workflow, tid TaskId, ct ConditionalTask) elPrediction {
	alts := ct.GetAlternatives()
	if len(alts) == 0 {
		return elPrediction{}
	}
	probs, source := policy.branchProbabilities(w, tid, alts)
	best := 0
	for i := 1; i < len(alts); i++ {
		if probs[i] > probs[best]+1e-12 {
			best = i
		}
	}
	return elPrediction{alt: alts[best], prob: probs[best], source: source}
}

// branchProbabilities stima la probabilità di ogni ramo (stesso ordine di
// alts), dalla sorgente più affidabile disponibile:
//  1. storico dei rami presi dalle richieste pianificate da questo nodo
//     (registrato in RequestCompleted e salvato su file, il "file di
//     backup" del ricevimento): l'origine conosce l'esito di ogni ChoiceTask
//     delle sue richieste, anche di quelli eseguiti su un nodo remoto;
//  2. metrica Prometheus branch_count (BranchFrequency, profiling del
//     cluster): copre anche i workflow mai visti da questo nodo, ma conta
//     solo i nodi con le metriche attive;
//  3. distribuzione uniforme.
func (policy *EnergyLessPolicy) branchProbabilities(w *Workflow, tid TaskId, alts []TaskId) ([]float64, string) {
	if probs := policy.branchHistory.probabilities(w, tid, alts); probs != nil {
		return probs, branchSourceHistory
	}
	if freq, ok := metrics.GetMetrics().BranchFrequency[string(tid)]; ok {
		probs := make([]float64, len(alts))
		sum := 0.0
		for i, a := range alts {
			probs[i] = freq[string(a)]
			sum += probs[i]
		}
		if sum > 0 {
			for i := range probs {
				probs[i] /= sum
			}
			return probs, branchSourcePrometheus
		}
	}
	probs := make([]float64, len(alts))
	for i := range probs {
		probs[i] = 1 / float64(len(alts))
	}
	return probs, branchSourceUniform
}

// presumedSkippedTasks sono i task che il piano considera scartati perché
// stanno solo su rami non previsti: stessa regola del motore (workflow.go,
// ExecuteTask, caso ConditionalTask), applicata al ramo previsto.
func presumedSkippedTasks(w *Workflow, predicted map[TaskId]elPrediction) map[TaskId]bool {
	out := make(map[TaskId]bool)
	for cid, pr := range predicted {
		ct, ok := w.Tasks[cid].(ConditionalTask)
		if !ok || pr.alt == "" {
			continue
		}
		keep := make(map[TaskId]bool)
		for _, t := range Visit(w, pr.alt, false) {
			keep[t.GetId()] = true
		}
		for _, a := range ct.GetAlternatives() {
			if a == pr.alt {
				continue
			}
			for _, t := range Visit(w, a, false) {
				if !keep[t.GetId()] {
					out[t.GetId()] = true
				}
			}
		}
	}
	return out
}

// remoteInputNode dice se tutti gli input (non "earlier") di un task sono
// stati prodotti sullo stesso nodo remoto senza passare dall'origine: in
// quel caso restituisce quel nodo. Serve per il ChoiceTask, che segue il
// nodo del predecessore (punto 36).
func remoteInputNode(inputs []elDataSource) (elCandidate, bool) {
	var node elCandidate
	found := false
	for _, in := range inputs {
		if in.earlier {
			continue
		}
		if in.loc.isLocal || in.viaOrigin {
			return elCandidate{}, false
		}
		if found && in.loc.key != node.key {
			return elCandidate{}, false
		}
		node, found = in.loc, true
	}
	return node, found
}

// isLastFunctionTaskOnPath è isLastFunctionTask seguendo anche i ChoiceTask
// lungo il ramo previsto (succ): se dopo ft il ramo previsto arriva alla fine
// del workflow senza altri FunctionTask, il risultato torna all'origine.
func isLastFunctionTaskOnPath(w *Workflow, ft *FunctionTask, succ func(Task) []TaskId) bool {
	next := ft.GetNext()
	for steps := 0; steps <= len(w.Tasks); steps++ {
		if next == "" {
			return true
		}
		switch t := w.Tasks[next].(type) {
		case *FunctionTask:
			return false
		case *EndTask:
			return true
		case ConditionalTask:
			s := succ(t)
			if len(s) != 1 {
				return false
			}
			next = s[0]
		case UnaryTask:
			next = t.GetNext()
		default:
			return false
		}
	}
	return false
}

// takenAlternative restituisce il ramo preso a runtime da un ChoiceTask già
// eseguito, se è diverso da quello previsto e non è nel piano (punto 36):
// un ramo non scartato (Skipped) e mai visitato dal piano. "" se la
// previsione era giusta.
func takenAlternative(ct ConditionalTask, predicted TaskId, p *Progress, visited map[TaskId]bool) TaskId {
	for _, a := range ct.GetAlternatives() {
		if a != predicted && !visited[a] && p.Status[a] != Skipped {
			return a
		}
	}
	return ""
}

// dropMispredicted controlla i ChoiceTask già eseguiti: se uno ha preso un
// ramo diverso da quello previsto, toglie dal piano tutti i task a valle del
// ChoiceTask non ancora eseguiti (ramo previsto, ora Skipped, e join
// successivi), ne rilascia le prenotazioni e li toglie dai visitati, così la
// ripianificazione del punto 27 riparte dal primo task del ramo preso e
// ripianifica anche il join. Restituisce mappe nuove e i ChoiceTask sbagliati.
func (policy *EnergyLessPolicy) dropMispredicted(r *Request, p *Progress, placement map[TaskId]*elEstimate, visited map[TaskId]bool, extras elPlanExtras) (map[TaskId]*elEstimate, map[TaskId]bool, elPlanExtras, []TaskId) {
	var wrong []TaskId
	for cid, pr := range extras.predicted {
		if p.Status[cid] != Executed {
			continue
		}
		ct, ok := r.W.Tasks[cid].(ConditionalTask)
		if !ok {
			continue
		}
		if takenAlternative(ct, pr.alt, p, visited) != "" {
			wrong = append(wrong, cid)
		}
	}
	if len(wrong) == 0 {
		return placement, visited, extras, nil
	}
	sort.Slice(wrong, func(i, j int) bool { return wrong[i] < wrong[j] })

	np := make(map[TaskId]*elEstimate, len(placement))
	for k, v := range placement {
		np[k] = v
	}
	nv := make(map[TaskId]bool, len(visited))
	for k, v := range visited {
		nv[k] = v
	}
	ne := extras.clone()

	for _, cid := range wrong {
		ct := r.W.Tasks[cid].(ConditionalTask)
		pr := ne.predicted[cid]
		taken := takenAlternative(ct, pr.alt, p, visited)
		var removed []TaskId
		released := make(map[TaskId]bool)
		for _, t := range Visit(r.W, cid, false) {
			tid := t.GetId()
			if tid == cid || p.Status[tid] == Executed {
				continue
			}
			if _, placed := np[tid]; placed {
				released[tid] = true
				removed = append(removed, tid)
			}
			delete(np, tid)
			delete(r.Variants, tid)
			delete(nv, tid)
			delete(ne.choiceNode, tid)
			delete(ne.predicted, tid) // ChoiceTask annidati: si riprevedono
		}
		delete(ne.predicted, cid)
		ne.missed[cid] = true
		policy.releaseTaskReservations(r.Id, released)
		sort.Slice(removed, func(i, j int) bool { return removed[i] < removed[j] })
		log.Printf("EnergyLess: richiesta %s, il ChoiceTask %s ha preso il ramo %s invece del ramo previsto %s (p=%.2f, %s): tolti dal piano %d task %v e rilasciate le loro prenotazioni, si ripianifica dal ramo preso",
			r.Id, cid, taken, pr.alt, pr.prob, pr.source, len(removed), removed)
	}
	return np, nv, ne, wrong
}

// releaseTaskReservations toglie le prenotazioni dei task indicati di una
// richiesta (ramo previsto non preso, punto 36).
func (policy *EnergyLessPolicy) releaseTaskReservations(requestId string, tasks map[TaskId]bool) {
	if len(tasks) == 0 {
		return
	}
	policy.resMu.Lock()
	defer policy.resMu.Unlock()
	kept := policy.reservations[:0]
	for _, res := range policy.reservations {
		if res.requestId == requestId && tasks[res.task] {
			continue
		}
		kept = append(kept, res)
	}
	policy.reservations = kept
}

// predictionsSummary descrive i rami previsti di un piano, per il log. Con
// choiceNode nil (visita del piano, prima del piazzamento) non si sa ancora
// dove girerà il ChoiceTask e non lo si scrive.
func predictionsSummary(predicted map[TaskId]elPrediction, choiceNode map[TaskId]string) string {
	ids := make([]TaskId, 0, len(predicted))
	for id := range predicted {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	parts := make([]string, 0, len(ids))
	for _, id := range ids {
		pr := predicted[id]
		if choiceNode == nil {
			parts = append(parts, fmt.Sprintf("%s -> %s (p=%.2f, %s)", id, pr.alt, pr.prob, pr.source))
			continue
		}
		where := "sull'origine"
		if node, ok := choiceNode[id]; ok {
			short := node
			if len(short) > 8 {
				short = short[len(short)-8:]
			}
			where = "su " + short
		}
		parts = append(parts, fmt.Sprintf("%s -> %s (p=%.2f, %s, eseguito %s)", id, pr.alt, pr.prob, pr.source, where))
	}
	return strings.Join(parts, "; ")
}

// ---------------------------------------------------------------------
// Storico dei rami (sorgente 1 di branchProbabilities).
// ---------------------------------------------------------------------

// elBranchHistory conta, per ogni ChoiceTask di ogni workflow, quante volte
// è stato preso ciascun ramo nelle richieste completate su questo nodo. Se
// è configurato un file (choice.history.file), lo si legge all'avvio e lo si
// riscrive dopo ogni aggiornamento, così il profilo sopravvive ai riavvii (la
// metrica Prometheus riparte da zero).
type elBranchHistory struct {
	mu     sync.Mutex
	file   string
	counts map[string]map[string]float64 // chiave stabile del ChoiceTask -> nome stabile del ramo -> volte
}

// [12/12] Chiavi stabili dello storico. Il parser ASL conserva il nome dello
// stato solo per i Task (FunctionTask); ChoiceTask, Pass, fine, fan-in ...
// ricevono un ID casuale, che cambia se il workflow viene registrato di
// nuovo (create-workflow --update): con l'ID come chiave lo storico si
// perderebbe. Il ChoiceTask si identifica quindi con il nome del workflow,
// i predecessori e i primi task dei rami, per esempio
//   euler_choice_default|Euler1|Lungo1,Corto1
// e ogni ramo con il nome del suo primo task.

// stableTaskName è il nome di un task che non cambia tra una registrazione
// e l'altra: l'ID per i FunctionTask (nome dello stato ASL), altrimenti il
// tipo del task seguito dai task vicini (in avanti per i rami, all'indietro
// per i predecessori), fino a depth livelli. Per esempio "pass>Lungo1".
func stableTaskName(w *Workflow, id TaskId, forward bool, depth int) string {
	t, ok := w.Tasks[id]
	if !ok {
		return string(id)
	}
	if _, isFunc := t.(*FunctionTask); isFunc {
		return string(id)
	}
	kind := taskKindName(t)
	if depth <= 0 {
		return kind
	}
	var near []TaskId
	sep := "<"
	if forward {
		sep = ">"
		if u, isUnary := t.(UnaryTask); isUnary && u.GetNext() != "" {
			near = []TaskId{u.GetNext()}
		}
	} else {
		near = w.GetPreviousTasks(id)
	}
	if len(near) == 0 {
		return kind
	}
	names := make([]string, 0, len(near))
	for _, n := range near {
		names = append(names, stableTaskName(w, n, forward, depth-1))
	}
	sort.Strings(names)
	return kind + sep + strings.Join(names, "+")
}

// taskKindName: "*workflow.EndTask" -> "end".
func taskKindName(t Task) string {
	s := fmt.Sprintf("%T", t)
	if i := strings.LastIndex(s, "."); i >= 0 {
		s = s[i+1:]
	}
	return strings.ToLower(strings.TrimSuffix(s, "Task"))
}

// choiceHistoryKey è la chiave stabile di un ChoiceTask nello storico.
func choiceHistoryKey(w *Workflow, choice TaskId) string {
	var prevs []string
	for _, p := range w.GetPreviousTasks(choice) {
		prevs = append(prevs, stableTaskName(w, p, false, 3))
	}
	sort.Strings(prevs)
	var alts []string
	if ct, ok := w.Tasks[choice].(ConditionalTask); ok {
		for _, a := range ct.GetAlternatives() {
			alts = append(alts, stableTaskName(w, a, true, 3))
		}
	}
	return w.Name + "|" + strings.Join(prevs, ",") + "|" + strings.Join(alts, ",")
}

// load legge il file dello storico, se esiste. Un file assente non è un
// errore (primo avvio).
func (h *elBranchHistory) load(file string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.file = file
	h.counts = make(map[string]map[string]float64)
	if file == "" {
		return
	}
	data, err := os.ReadFile(file)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Printf("EnergyLess: impossibile leggere lo storico dei rami %q: %v (si riparte da zero)", file, err)
		}
		return
	}
	if err := json.Unmarshal(data, &h.counts); err != nil {
		log.Printf("EnergyLess: storico dei rami %q non valido: %v (si riparte da zero)", file, err)
		h.counts = make(map[string]map[string]float64)
		return
	}
	log.Printf("EnergyLess: storico dei rami letto da %q: %d ChoiceTask", file, len(h.counts))
}

// probabilities restituisce le frequenze dei rami (ordine di alts), o nil se
// lo storico non ha osservazioni per quel ChoiceTask.
func (h *elBranchHistory) probabilities(w *Workflow, choice TaskId, alts []TaskId) []float64 {
	key := choiceHistoryKey(w, choice)
	names := make([]string, len(alts))
	for i, a := range alts {
		names[i] = stableTaskName(w, a, true, 3)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	c, ok := h.counts[key]
	if !ok {
		return nil
	}
	probs := make([]float64, len(alts))
	sum := 0.0
	for i := range alts {
		probs[i] = c[names[i]]
		sum += probs[i]
	}
	if sum <= 0 {
		return nil
	}
	for i := range probs {
		probs[i] /= sum
	}
	return probs
}

// record registra i rami presi dai ChoiceTask di una richiesta completata e,
// se c'è un file, lo riscrive (scrittura su file temporaneo + rename, per non
// lasciare un file a metà).
func (h *elBranchHistory) record(w *Workflow, taken map[TaskId]TaskId) {
	if len(taken) == 0 {
		return
	}
	keys := make(map[string]string, len(taken)) // chiave del ChoiceTask -> nome del ramo
	for choice, alt := range taken {
		keys[choiceHistoryKey(w, choice)] = stableTaskName(w, alt, true, 3)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.counts == nil {
		h.counts = make(map[string]map[string]float64)
	}
	for key, alt := range keys {
		if h.counts[key] == nil {
			h.counts[key] = make(map[string]float64)
		}
		h.counts[key][alt]++
	}
	if h.file == "" {
		return
	}
	data, err := json.MarshalIndent(h.counts, "", "  ")
	if err != nil {
		log.Printf("EnergyLess: impossibile serializzare lo storico dei rami: %v", err)
		return
	}
	tmp := h.file + ".tmp"
	if dir := filepath.Dir(h.file); dir != "" {
		_ = os.MkdirAll(dir, 0o755)
	}
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		log.Printf("EnergyLess: impossibile scrivere lo storico dei rami %q: %v", h.file, err)
		return
	}
	if err := os.Rename(tmp, h.file); err != nil {
		log.Printf("EnergyLess: impossibile aggiornare lo storico dei rami %q: %v", h.file, err)
	}
}

// takenBranches ricava dallo stato finale di una richiesta il ramo preso da
// ogni ChoiceTask eseguito: tra i rami non scartati, quello che non è a valle
// di un altro ramo non scartato (un ramo può portare direttamente al join,
// che non viene scartato perché raggiunto anche dal ramo preso).
func takenBranches(w *Workflow, p *Progress) map[TaskId]TaskId {
	taken := make(map[TaskId]TaskId)
	if p == nil {
		return taken
	}
	for id, task := range w.Tasks {
		ct, ok := task.(ConditionalTask)
		if !ok || p.Status[id] != Executed {
			continue
		}
		var alive []TaskId
		for _, a := range ct.GetAlternatives() {
			if p.Status[a] != Skipped && !containsTaskId(alive, a) {
				alive = append(alive, a)
			}
		}
		var roots []TaskId
		for _, a := range alive {
			downstream := false
			for _, b := range alive {
				if b == a {
					continue
				}
				for _, t := range Visit(w, b, false) {
					if t.GetId() == a {
						downstream = true
						break
					}
				}
				if downstream {
					break
				}
			}
			if !downstream {
				roots = append(roots, a)
			}
		}
		if len(roots) == 1 {
			taken[id] = roots[0]
		}
	}
	return taken
}

func containsTaskId(list []TaskId, id TaskId) bool {
	for _, x := range list {
		if x == id {
			return true
		}
	}
	return false
}
