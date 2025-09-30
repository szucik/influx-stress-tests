package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/cenkalti/backoff/v4"
	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	"github.com/influxdata/influxdb-client-go/v2/api"
)

const (
	url        = "http://172.17.0.2:8086"                                                                   // Adres InfluxDB
	token      = "kkmkjrYNVnRoxE6Tqf3oIOAjXn0gtXLOLvludQKqt0P8r9K58nzF1APAxEvrv3rkzQfIGk7IwF716qmtzh0MEw==" // Token autoryzacji
	org        = "my-org"                                                                                   // Organizacja
	bucket     = "szu-bucket"                                                                               // Bucket z danymi
	numGorutyn = 10                                                                                         // Liczba gorutyn
	maxRetries = 3                                                                                          // Maksymalna liczba prób
)

func main() {
	// Tworzenie klienta InfluxDB
	client := influxdb2.NewClient(url, token)
	defer client.Close()

	queryAPI := client.QueryAPI(org)

	// WaitGroup do synchronizacji gorutyn
	var wg sync.WaitGroup

	// Kanał do obsługi sygnału przerwania
	stopChan := make(chan struct{})
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Uruchamianie 10 gorutyn
	for i := 0; i < numGorutyn; i++ {
		wg.Add(1)
		go func(gorutinaID int) {
			defer wg.Done()
			for {
				select {
				case <-stopChan:
					log.Printf("Gorutina %d: Otrzymano sygnał zatrzymania, wychodzę", gorutinaID)
					return
				default:
					// Wykonaj zapytanie z retry
					err := executeQueryWithRetry(queryAPI, bucket, gorutinaID)
					if err != nil {
						log.Printf("Gorutina %d: Trwały błąd po retry: %v", gorutinaID, err)
						// Kontynuuj pętlę mimo błędu
						continue
					}
				}
			}
		}(i)
	}

	// Czekaj na sygnał przerwania
	<-sigChan
	log.Println("Otrzymano sygnał przerwania, zatrzymuję gorutyny...")
	close(stopChan)

	// Czekaj na zakończenie gorutyn
	wg.Wait()
	log.Println("Wszystkie gorutyny zakończone. Aplikacja zakończona.")
}

// executeQueryWithRetry wykonuje zapytanie z mechanizmem retry
func executeQueryWithRetry(queryAPI api.QueryAPI, bucket string, gorutinaID int) error {
	query := fmt.Sprintf(`
		from(bucket: "%s")
		|> range(start: -1h)
		|> filter(fn: (r) => r._measurement == "cpu")
		|> mean()
	`, bucket)

	// Konfiguracja exponential backoff
	b := backoff.NewExponentialBackOff()
	b.MaxElapsedTime = 10 * time.Second // Max czas na wszystkie próby
	b.InitialInterval = 100 * time.Millisecond

	// Funkcja do ponawiania
	var attempt int
	operation := func() error {
		attempt++
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		result, err := queryAPI.Query(ctx, query)
		if err != nil {
			log.Printf("Gorutina %d, próba %d: Błąd zapytania: %v", gorutinaID, attempt, err)
			return err
		}

		// Przetwarzaj wyniki
		for result.Next() {
			record := result.Record()
			log.Printf("Gorutina %d, próba %d: Wartość: %v (czas: %v)", gorutinaID, attempt, record.Value(), record.Time())
		}

		if result.Err() != nil {
			log.Printf("Gorutina %d, próba %d: Błąd przetwarzania: %v", gorutinaID, attempt, result.Err())
			return result.Err()
		}

		return nil
	}

	// Wykonaj z retry
	err := backoff.Retry(operation, backoff.WithMaxRetries(b, maxRetries))
	if err != nil {
		return fmt.Errorf("nie udało się po %d próbach: %v", maxRetries, err)
	}

	return nil
}
