package workflow

import (
	"sync"
	"time"
)

// [punto 42, 02/01] CO2 dei cloud senza attese durante la pianificazione.
//
// Prima ogni piano interrogava /status di ciascuna area cloud, una dopo
// l'altra, e aspettava le risposte: su GCP circa 125 ms per richiesta (28 ms
// di andata e ritorno verso Varsavia più 96 ms verso la Virginia), quanto
// l'intera esecuzione di eurosat su un edge. Ora l'ultimo valore ricevuto si
// usa subito e si aggiorna in background. L'intensità cambia al ritmo della
// traccia (una riga ogni 60 s), quindi un valore vecchio di pochi secondi è
// equivalente, come già per i vicini edge, la cui CO2 arriva con l'heartbeat.
const (
	cloudCO2Fresh    = 5 * time.Second  // entro questa età il valore si usa e basta
	cloudCO2MaxStale = 60 * time.Second // oltre questa età si aspetta una nuova risposta
)

// elCloudCO2 conserva l'ultima CO2Intensity ricevuta da ciascuna area cloud.
type elCloudCO2 struct {
	mu      sync.Mutex
	entries map[string]*elCloudCO2Entry
}

type elCloudCO2Entry struct {
	value      float64
	at         time.Time // istante dell'ultima risposta valida
	refreshing bool      // c'è già un aggiornamento in corso
}

// get restituisce la CO2 dell'area:
//   - valore recente (cloudCO2Fresh): quello in memoria;
//   - valore fino a cloudCO2MaxStale: quello in memoria, e parte un
//     aggiornamento in background (uno solo per area);
//   - nessun valore, o più vecchio: si interroga il cloud e si aspetta.
//
// known è false solo se l'area non ha mai risposto; err è l'errore della query
// fatta in questa chiamata (con known vero si usa l'ultimo valore noto).
func (c *elCloudCO2) get(area string, fetch func() (float64, error)) (value float64, known bool, err error) {
	c.mu.Lock()
	e := c.entries[area]
	if e != nil {
		age := time.Since(e.at)
		if age <= cloudCO2MaxStale {
			value = e.value
			if age > cloudCO2Fresh && !e.refreshing {
				e.refreshing = true
				go func() {
					_, _ = c.refresh(area, fetch)
				}()
			}
			c.mu.Unlock()
			return value, true, nil
		}
		value, known = e.value, true
	}
	c.mu.Unlock()

	v, err := c.refresh(area, fetch)
	if err != nil {
		return value, known, err
	}
	return v, true, nil
}

// refresh interroga il cloud (fuori dal lock) e salva il valore ricevuto; con
// un errore il valore precedente resta.
func (c *elCloudCO2) refresh(area string, fetch func() (float64, error)) (float64, error) {
	v, err := fetch()
	c.mu.Lock()
	defer c.mu.Unlock()
	if err != nil {
		if e := c.entries[area]; e != nil {
			e.refreshing = false
		}
		return 0, err
	}
	if c.entries == nil {
		c.entries = make(map[string]*elCloudCO2Entry)
	}
	c.entries[area] = &elCloudCO2Entry{value: v, at: time.Now()}
	return v, nil
}
