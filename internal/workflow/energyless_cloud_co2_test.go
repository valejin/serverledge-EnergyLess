package workflow

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// Punto 42: la CO2 dei cloud non fa aspettare la pianificazione.
func TestCloudCO2Cache(t *testing.T) {
	var c elCloudCO2
	var calls atomic.Int32
	slow := func(v float64) func() (float64, error) {
		return func() (float64, error) {
			calls.Add(1)
			time.Sleep(50 * time.Millisecond)
			return v, nil
		}
	}
	age := func(d time.Duration) {
		c.mu.Lock()
		c.entries["a"].at = time.Now().Add(-d)
		c.mu.Unlock()
	}

	// prima volta: si aspetta la risposta
	if v, known, err := c.get("a", slow(100)); v != 100 || !known || err != nil {
		t.Fatalf("prima query: %v %v %v", v, known, err)
	}
	// valore recente: nessuna query
	if v, _, _ := c.get("a", slow(200)); v != 100 || calls.Load() != 1 {
		t.Fatalf("valore recente: %v, query %d", v, calls.Load())
	}
	// valore di 10 s: si usa subito, con un solo aggiornamento in background
	age(10 * time.Second)
	start := time.Now()
	for i := 0; i < 5; i++ {
		if v, _, _ := c.get("a", slow(200)); v != 100 {
			t.Fatalf("durante l'aggiornamento: %v", v)
		}
	}
	if d := time.Since(start); d > 30*time.Millisecond {
		t.Fatalf("la lettura ha aspettato %v", d)
	}
	time.Sleep(150 * time.Millisecond)
	if v, _, _ := c.get("a", slow(300)); v != 200 || calls.Load() != 2 {
		t.Fatalf("dopo l'aggiornamento: %v, query %d", v, calls.Load())
	}
	// valore troppo vecchio: si aspetta quello nuovo
	age(2 * time.Minute)
	if v, _, _ := c.get("a", slow(300)); v != 300 {
		t.Fatalf("valore scaduto: %v", v)
	}
	// cloud irraggiungibile: resta l'ultimo valore noto
	fail := func() (float64, error) { return 0, errors.New("giù") }
	age(2 * time.Minute)
	if v, known, err := c.get("a", fail); v != 300 || !known || err == nil {
		t.Fatalf("cloud giù: %v %v %v", v, known, err)
	}
	if _, known, err := c.get("b", fail); known || err == nil {
		t.Fatalf("area mai raggiunta: %v %v", known, err)
	}
	// un aggiornamento in background fallito non blocca i successivi
	age(10 * time.Second)
	c.get("a", fail)
	time.Sleep(20 * time.Millisecond)
	c.get("a", slow(400))
	time.Sleep(150 * time.Millisecond)
	if v, _, _ := c.get("a", fail); v != 400 {
		t.Fatalf("dopo un aggiornamento fallito: %v", v)
	}
}
