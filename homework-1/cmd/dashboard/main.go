package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"time"
)

var client = &http.Client{Timeout: 10 * time.Second}

func main() {
	endpoints, err := fetchEndpoints(mustEnv("APP_URL"))
	if err != nil {
		log.Fatalf("fetch handlers: %v", err)
	}
	err = saveDashboard(mustEnv("GRAFANA_URL"), mustEnv("GRAFANA_ADMIN_USER"), mustEnv("GRAFANA_ADMIN_PASSWORD"),
		buildDashboard(endpoints))
	if err != nil {
		log.Fatalf("save dashboard: %v", err)
	}
	log.Printf("dashboard saved, handlers: %d", len(endpoints))
}

func fetchEndpoints(appURL string) ([]endpoint, error) {
	resp, err := client.Get(appURL + "/handlers")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected status %s", resp.Status)
	}
	var endpoints []endpoint
	if err := json.NewDecoder(resp.Body).Decode(&endpoints); err != nil {
		return nil, err
	}
	return endpoints, nil
}

func saveDashboard(grafanaURL, user, password string, dashboard object) error {
	body, err := json.Marshal(object{"dashboard": dashboard, "overwrite": true})
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, grafanaURL+"/api/dashboards/db", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.SetBasicAuth(user, password)

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		message, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("%s: %s", resp.Status, message)
	}
	return nil
}

func mustEnv(name string) string {
	value := os.Getenv(name)
	if value == "" {
		log.Fatalf("%s is not set", name)
	}
	return value
}
