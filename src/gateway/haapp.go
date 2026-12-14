package gateway

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// AppInfo is what the Supervisor tells this HA app about itself at
// base+"/addons/self/info": its slug, which Intercom Satellite needs to reach
// the relay through ingress, and its ingress port. config.yaml sets
// ingress_port: 0, so the Supervisor picks a free port on the host network,
// and the page has to listen there.
func AppInfo(base, token string) (slug string, ingressPort int, err error) {
	req, err := http.NewRequest(http.MethodGet, base+"/addons/self/info", nil)
	if err != nil {
		return "", 0, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	c := http.Client{Timeout: 10 * time.Second}
	res, err := c.Do(req)
	if err != nil {
		return "", 0, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return "", 0, fmt.Errorf("supervisor answered HTTP %d", res.StatusCode)
	}
	var info struct {
		Data struct {
			Slug        string `json:"slug"`
			IngressPort int    `json:"ingress_port"`
		} `json:"data"`
	}
	if err := json.NewDecoder(res.Body).Decode(&info); err != nil {
		return "", 0, fmt.Errorf("supervisor's answer: %w", err)
	}
	if info.Data.Slug == "" {
		return "", 0, fmt.Errorf("supervisor gave no slug")
	}
	if info.Data.IngressPort <= 0 || info.Data.IngressPort > 65535 {
		return "", 0, fmt.Errorf("supervisor gave no ingress port")
	}
	return info.Data.Slug, info.Data.IngressPort, nil
}
