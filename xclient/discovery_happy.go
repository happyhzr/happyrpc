package xclient

import (
	"log"
	"net/http"
	"strings"
	"time"
)

type HappyRegistryDiscovery struct {
	*MultiServersDiscovery
	registry   string
	timeout    time.Duration
	lastUpdate time.Time
}

const defaultUpdateTimeout = time.Second * 10

func NewHappyRegistryDiscovery(registerAddr string, timeout time.Duration) *HappyRegistryDiscovery {
	if timeout == 0 {
		timeout = defaultUpdateTimeout
	}
	d := &HappyRegistryDiscovery{
		MultiServersDiscovery: NewMultiServerDiscovery([]string{}),
		registry:              registerAddr,
		timeout:               timeout,
	}
	return d
}

func (d *HappyRegistryDiscovery) Update(servers []string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.servers = servers
	d.lastUpdate = time.Now()
	return nil
}

func (d *HappyRegistryDiscovery) Refresh() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.lastUpdate.Add(d.timeout).After(time.Now()) {
		return nil
	}
	log.Println("rpc registry: refresh servers from registry", d.registry)
	resp, err := http.Get(d.registry)
	if err != nil {
		log.Println("rpc registry refresh err:", err)
		return err
	}
	servers := strings.Split(resp.Header.Get("X-Happyrpc-Servers"), ",")
	d.servers = make([]string, 0, len(servers))
	for _, server := range servers {
		if strings.TrimSpace(server) != "" {
			d.servers = append(d.servers, strings.TrimSpace(server))
		}
	}
	d.lastUpdate = time.Now()
	return nil
}

func (d *HappyRegistryDiscovery) Get(mode SelectMode) (string, error) {
	err := d.Refresh()
	if err != nil {
		return "", err
	}
	return d.MultiServersDiscovery.Get(mode)
}

func (d *HappyRegistryDiscovery) GetAll() ([]string, error) {
	err := d.Refresh()
	if err != nil {
		return nil, err
	}
	return d.MultiServersDiscovery.GetAll()
}
