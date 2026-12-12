package workflow

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"os"

	"gopkg.in/yaml.v3"

	"github.com/serverledge-faas/serverledge/internal/config"
)

// ---------------------------------------------------------------------
// Configurazione di EnergyLessPolicy da file YAML dedicato.
//
// Stesso schema di Co2QosAwarePolicy (chiave "policy.general.config.path" +
// LoadPolicyConfig + yaml.Unmarshal in internal/scheduling): il percorso del
// file è indicato nel file di configurazione principale del nodo con la
// chiave WORKFLOW_OFFLOADING_POLICY_ENERGYLESS_CONFIG_PATH, e i parametri
// della policy stanno in un file a parte.
//
// Priorità dei valori, dal più forte al più debole:
//  1. (solo soglia di accuratezza) RequestQoS.MinAccuracy della richiesta;
//  2. valore presente nel file YAML dedicato;
//  3. chiave già esistente nel file di configurazione principale
//     (workflow.offloading.policy.energyless.*), mantenuta come fallback per
//     non rompere le configurazioni già in uso;
//  4. default scritto nel codice.
//
// Il file è facoltativo: se la chiave del percorso manca, o il file non è
// leggibile/valido, la policy parte comunque con i valori ai punti 3-4 (e lo
// segnala nel log) invece di fallire.
// ---------------------------------------------------------------------

// energyLessFileConfig è il contenuto del file YAML. I campi sono puntatori
// per distinguere "chiave assente" da "valore 0" (0 è un valore legittimo,
// ad es. per annullare il peso di un termine dell'obiettivo).
type energyLessFileConfig struct {
	WeightTime   *float64 `yaml:"weight.time"`
	WeightEnergy *float64 `yaml:"weight.energy"`
	WeightCarbon *float64 `yaml:"weight.carbon"`
	WeightCost   *float64 `yaml:"weight.cost"`

	PlacementTTL       *int     `yaml:"placement.ttl"`
	DefaultMinAccuracy *float64 `yaml:"default.min.accuracy"`

	NodeTransferCost  *float64 `yaml:"node2datastore.transfer.cost"`
	CloudTransferCost *float64 `yaml:"cloud2datastore.transfer.cost"`
	NodeStorageCost   *float64 `yaml:"node2datastore.storage.cost"`
	CloudStorageCost  *float64 `yaml:"cloud2datastore.storage.cost"`

	// Tempi di ripiego (punto 18 in energyless_policy.go): usati solo quando
	// per una coppia (nodo, funzione) non esiste ancora una metrica Prometheus.
	DefaultExecTime *float64 `yaml:"default.exec.time"`
	DefaultInitTime *float64 `yaml:"default.init.time"`

	// File con i valori misurati dal tuning (punto 20, energyless_tuning.go).
	TuningFile *string `yaml:"tuning.file"`

	// Numero di core di un nodo cloud (punto 22 in energyless_policy.go): la
	// potenza di un core è consumption.processing.power / core. Per i nodi
	// edge il numero di core arriva con l'heartbeat (TotalCPU) o da
	// pool.cpus in locale; per il cloud non c'è questo dato.
	CloudCores *float64 `yaml:"cloud.cores"`

	// [punto 30, ricevimento del 18/11] Strategia per il vincolo globale di
	// accuratezza: "greedy" (soglia / accChain, come l'Alg. 1) oppure
	// "corrected" (fattore correttivo 1 - β^(γ·n) sulla catena). β e γ sono
	// costanti di configurazione per le prove di confronto.
	AccuracyStrategy         *string  `yaml:"accuracy.strategy"`
	AccuracyBeta             *float64 `yaml:"accuracy.correction.beta"`
	AccuracyBetaFromVariants *bool    `yaml:"accuracy.correction.beta.from.variants"`
	AccuracyGamma            *float64 `yaml:"accuracy.correction.gamma"`

	// [punto 35, prof. Russo Russo 11/12] Strategia "budget": dopo n task la
	// catena deve valere almeno α_min^(1 - ((N_tot - n)/N_tot)^γ); con γ = 1
	// (default, versione base) è α_min^(n/N_tot).
	AccuracyBudgetGamma *float64 `yaml:"accuracy.budget.gamma"`

	// [punto 36, ricevimento del 07/12] Gestione dei ChoiceTask:
	// "most-probable" (default: piano unico con il ramo più probabile,
	// ripianificazione solo se a runtime si prende un altro ramo) oppure
	// "replan" (comportamento del punto 27: piano fermo al ChoiceTask e
	// ripianificazione dopo). choice.history.file: file JSON in cui salvare
	// lo storico dei rami presi (profilo che sopravvive ai riavvii).
	ChoiceStrategy    *string `yaml:"choice.strategy"`
	ChoiceHistoryFile *string `yaml:"choice.history.file"`
}

// energyLessParams sono i parametri risolti (file > chiavi principali >
// default) che Init() copia nella policy.
type energyLessParams struct {
	weights            energyLessWeights
	placementTTL       int
	defaultMinAccuracy float64
	nodeTransferCost   float64
	cloudTransferCost  float64
	nodeStorageCost    float64
	cloudStorageCost   float64
	defaultExecTime    float64 // secondi, ripiego senza metrica di esecuzione
	defaultInitTime    float64 // secondi, ripiego senza metrica di init (cold start)
	tuning             energyLessTuning
	cloudCores         float64 // core di un nodo cloud, per la potenza di un core (punto 22)
	accuracy           energyLessAccuracyParams
	choice             elChoiceParams // punto 36
}

// Strategie per il vincolo globale di accuratezza (punto 30).
const (
	accuracyStrategyGreedy    = "greedy"
	accuracyStrategyCorrected = "corrected"
	accuracyStrategyBudget    = "budget" // punto 35

	defaultAccuracyBeta        = 0.2 // perdita media di accuratezza delle varianti (esempio del 18/11)
	defaultAccuracyGamma       = 1.0 // il prof. indica γ tra 1/2 e 1
	defaultAccuracyBudgetGamma = 1.0 // versione base α_min^(n/N_tot), da provare per prima (11/12)
)

// energyLessAccuracyParams sono i parametri del fattore correttivo
// dell'accuratezza (punto 30).
type energyLessAccuracyParams struct {
	strategy         string  // greedy | corrected | budget
	beta             float64 // β, perdita media di accuratezza delle varianti (corrected)
	betaFromVariants bool    // se true, β si calcola a ogni piano dalle varianti del workflow (corrected)
	gamma            float64 // γ, velocità con cui la correzione si riassorbe (corrected)
	budgetGamma      float64 // γ della strategia budget (punto 35); 1 = versione base
}

// loadEnergyLessParams risolve i parametri della policy. Parte dai valori
// letti dalle chiavi principali (con gli stessi default di prima, quindi
// nessun cambio di comportamento senza file) e li sovrascrive con quelli del
// file YAML dedicato, se configurato.
func loadEnergyLessParams() energyLessParams {
	p := energyLessParams{
		weights: energyLessWeights{
			time:   config.GetFloat(config.WORKFLOW_OFFLOADING_POLICY_ENERGYLESS_WEIGHT_TIME, 0.25),
			energy: config.GetFloat(config.WORKFLOW_OFFLOADING_POLICY_ENERGYLESS_WEIGHT_ENERGY, 0.25),
			carbon: config.GetFloat(config.WORKFLOW_OFFLOADING_POLICY_ENERGYLESS_WEIGHT_CARBON, 0.25),
			cost:   config.GetFloat(config.WORKFLOW_OFFLOADING_POLICY_ENERGYLESS_WEIGHT_COST, 0.25),
		},
		placementTTL:       config.GetInt(config.WORKFLOW_OFFLOADING_POLICY_ENERGYLESS_PLACEMENT_TTL, 9999),
		defaultMinAccuracy: defaultMinAccuracy,
		nodeTransferCost:   config.GetFloat(config.WORKFLOW_OFFLOADING_POLICY_ENERGYLESS_NODE_TO_DATA_STORE_TRANSFER_COST, 0.0),
		cloudTransferCost:  config.GetFloat(config.WORKFLOW_OFFLOADING_POLICY_ENERGYLESS_CLOUD_TO_DATA_STORE_TRANSFER_COST, 0.0),
		nodeStorageCost:    config.GetFloat(config.WORKFLOW_OFFLOADING_POLICY_ENERGYLESS_NODE_TO_DATA_STORE_STORAGE_COST, 0.0),
		cloudStorageCost:   config.GetFloat(config.WORKFLOW_OFFLOADING_POLICY_ENERGYLESS_CLOUD_TO_DATA_STORE_STORAGE_COST, 0.0),
		defaultExecTime:    defaultFallbackTime,
		defaultInitTime:    defaultFallbackTime,
		cloudCores:         defaultCloudCores,
		accuracy: energyLessAccuracyParams{
			strategy:    accuracyStrategyGreedy,
			beta:        defaultAccuracyBeta,
			gamma:       defaultAccuracyGamma,
			budgetGamma: defaultAccuracyBudgetGamma,
		},
		choice: elChoiceParams{strategy: choiceStrategyMostProbable},
	}

	path := config.GetString(config.WORKFLOW_OFFLOADING_POLICY_ENERGYLESS_CONFIG_PATH, "")
	if path == "" {
		log.Printf("EnergyLess: no dedicated config file (%s not set), using main config keys and defaults",
			config.WORKFLOW_OFFLOADING_POLICY_ENERGYLESS_CONFIG_PATH)
		logEnergyLessParams(p, "")
		return p
	}

	fc, err := readEnergyLessFileConfig(path)
	if err != nil {
		log.Printf("EnergyLess: could not load config file %q: %v (using main config keys and defaults)", path, err)
		logEnergyLessParams(p, "")
		return p
	}

	nonNegative := func(v float64) bool { return v >= 0 }
	overrideFloat(&p.weights.time, fc.WeightTime, "weight.time", nonNegative)
	overrideFloat(&p.weights.energy, fc.WeightEnergy, "weight.energy", nonNegative)
	overrideFloat(&p.weights.carbon, fc.WeightCarbon, "weight.carbon", nonNegative)
	overrideFloat(&p.weights.cost, fc.WeightCost, "weight.cost", nonNegative)
	overrideFloat(&p.nodeTransferCost, fc.NodeTransferCost, "node2datastore.transfer.cost", nonNegative)
	overrideFloat(&p.cloudTransferCost, fc.CloudTransferCost, "cloud2datastore.transfer.cost", nonNegative)
	overrideFloat(&p.nodeStorageCost, fc.NodeStorageCost, "node2datastore.storage.cost", nonNegative)
	overrideFloat(&p.cloudStorageCost, fc.CloudStorageCost, "cloud2datastore.storage.cost", nonNegative)
	positive := func(v float64) bool { return v > 0 }
	overrideFloat(&p.defaultExecTime, fc.DefaultExecTime, "default.exec.time", positive)
	overrideFloat(&p.defaultInitTime, fc.DefaultInitTime, "default.init.time", positive)
	overrideFloat(&p.cloudCores, fc.CloudCores, "cloud.cores", positive)
	overrideFloat(&p.defaultMinAccuracy, fc.DefaultMinAccuracy, "default.min.accuracy",
		func(v float64) bool { return v > 0 && v <= 1 })

	// [punto 30] Strategia e parametri del vincolo di accuratezza.
	if fc.AccuracyStrategy != nil {
		switch *fc.AccuracyStrategy {
		case accuracyStrategyGreedy, accuracyStrategyCorrected, accuracyStrategyBudget:
			p.accuracy.strategy = *fc.AccuracyStrategy
		default:
			log.Printf("EnergyLess: invalid accuracy.strategy=%q in config file (must be %q, %q or %q), ignored",
				*fc.AccuracyStrategy, accuracyStrategyGreedy, accuracyStrategyCorrected, accuracyStrategyBudget)
		}
	}
	overrideFloat(&p.accuracy.beta, fc.AccuracyBeta, "accuracy.correction.beta",
		func(v float64) bool { return v >= 0 && v < 1 })
	overrideFloat(&p.accuracy.gamma, fc.AccuracyGamma, "accuracy.correction.gamma",
		func(v float64) bool { return v >= 0.5 && v <= 1 })
	if fc.AccuracyBetaFromVariants != nil {
		p.accuracy.betaFromVariants = *fc.AccuracyBetaFromVariants
	}
	// [punto 35] γ della strategia budget: > 0 (γ < 1 più prudente all'inizio,
	// γ > 1 meno prudente).
	overrideFloat(&p.accuracy.budgetGamma, fc.AccuracyBudgetGamma, "accuracy.budget.gamma", positive)

	// [punto 36] Strategia dei ChoiceTask e file dello storico dei rami.
	if fc.ChoiceStrategy != nil {
		switch *fc.ChoiceStrategy {
		case choiceStrategyMostProbable, choiceStrategyReplan:
			p.choice.strategy = *fc.ChoiceStrategy
		default:
			log.Printf("EnergyLess: invalid choice.strategy=%q in config file (must be %q or %q), ignored",
				*fc.ChoiceStrategy, choiceStrategyMostProbable, choiceStrategyReplan)
		}
	}
	if fc.ChoiceHistoryFile != nil {
		p.choice.historyFile = *fc.ChoiceHistoryFile
	}

	if fc.TuningFile != nil && *fc.TuningFile != "" {
		if t, err := loadEnergyLessTuning(*fc.TuningFile); err != nil {
			log.Printf("EnergyLess: could not load tuning file %q: %v (using only Prometheus metrics and defaults)", *fc.TuningFile, err)
		} else {
			p.tuning = t
		}
	}

	if fc.PlacementTTL != nil {
		if *fc.PlacementTTL > 0 {
			p.placementTTL = *fc.PlacementTTL
		} else {
			log.Printf("EnergyLess: invalid placement.ttl=%d in %q (must be > 0), ignored", *fc.PlacementTTL, path)
		}
	}

	logEnergyLessParams(p, path)
	return p
}

// readEnergyLessFileConfig legge e valida la struttura del file YAML. Con
// KnownFields(true) una chiave scritta male (es. "weigth.time") produce un
// errore invece di essere ignorata in silenzio. Un file vuoto è valido
// (equivale a "nessuna sovrascrittura").
func readEnergyLessFileConfig(path string) (energyLessFileConfig, error) {
	var fc energyLessFileConfig
	data, err := os.ReadFile(path)
	if err != nil {
		return fc, err
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&fc); err != nil && !errors.Is(err, io.EOF) {
		return energyLessFileConfig{}, err
	}
	return fc, nil
}

// overrideFloat copia *src in *dst se la chiave era presente nel file (src !=
// nil) e il valore è valido; un valore non valido viene scartato con un
// avviso e resta quello di fallback.
func overrideFloat(dst *float64, src *float64, key string, valid func(float64) bool) {
	if src == nil {
		return
	}
	if !valid(*src) {
		log.Printf("EnergyLess: invalid %s=%v in config file, ignored", key, *src)
		return
	}
	*dst = *src
}

func logEnergyLessParams(p energyLessParams, path string) {
	source := "main config keys/defaults"
	if path != "" {
		source = "file " + path
	}
	log.Printf("EnergyLess: parameters from %s: weights(time=%.3g energy=%.3g carbon=%.3g cost=%.3g) placementTTL=%d defaultMinAccuracy=%.3g defaultExecTime=%.3gs defaultInitTime=%.3gs cloudCores=%.3g",
		source, p.weights.time, p.weights.energy, p.weights.carbon, p.weights.cost, p.placementTTL, p.defaultMinAccuracy, p.defaultExecTime, p.defaultInitTime, p.cloudCores)
	switch p.accuracy.strategy {
	case accuracyStrategyBudget:
		log.Printf("EnergyLess: vincolo di accuratezza: strategia budget (catena dopo n task >= soglia^(1 - ((N_tot-n)/N_tot)^gamma), gamma=%.3g)",
			p.accuracy.budgetGamma)
	case accuracyStrategyCorrected:
		beta := fmt.Sprintf("%.3g", p.accuracy.beta)
		if p.accuracy.betaFromVariants {
			beta = "dalle varianti"
		}
		log.Printf("EnergyLess: vincolo di accuratezza: strategia corrected (fattore 1 - beta^(gamma*n), beta=%s, gamma=%.3g)",
			beta, p.accuracy.gamma)
	default:
		log.Printf("EnergyLess: vincolo di accuratezza: strategia greedy (soglia / catena)")
	}
	history := "solo in memoria"
	if p.choice.historyFile != "" {
		history = "file " + p.choice.historyFile
	}
	switch p.choice.strategy {
	case choiceStrategyReplan:
		log.Printf("EnergyLess: ChoiceTask: strategia replan (piano fermo al ChoiceTask, ripianificazione dopo l'esecuzione), storico dei rami %s", history)
	default:
		log.Printf("EnergyLess: ChoiceTask: strategia most-probable (piano unico con il ramo più probabile), storico dei rami %s", history)
	}
}
