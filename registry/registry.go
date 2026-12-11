package registry

import (
	"log"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

type HappyRegistry struct {
	timeout time.Duration
	mu      sync.Mutex
	servers map[string]*ServerItem
}

type ServerItem struct {
	Addr  string
	start time.Time
}

const (
	defaultPath    = "/_happyrpc_/registry"
	defaultTimeout = time.Minute * 5
)

func New(timeout time.Duration) *HappyRegistry {
	return &HappyRegistry{
		servers: map[string]*ServerItem{},
		timeout: timeout,
	}
}

var DefaultHappyRegister = New(defaultTimeout)

func (hr *HappyRegistry) putServer(addr string) {
	hr.mu.Lock()
	defer hr.mu.Unlock()
	s := hr.servers[addr]
	if s == nil {
		hr.servers[addr] = &ServerItem{
			Addr:  addr,
			start: time.Now(),
		}
	} else {
		s.start = time.Now()
	}
}

func (hr *HappyRegistry) aliveServers() []string {
	hr.mu.Lock()
	defer hr.mu.Unlock()
	alive := []string{}
	for addr, s := range hr.servers {
		if hr.timeout == 0 || s.start.Add(hr.timeout).After(time.Now()) {
			alive = append(alive, addr)
		} else {
			delete(hr.servers, addr)
		}
	}
	sort.Strings(alive)
	return alive
}

func (hr *HappyRegistry) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	switch req.Method {
	case "GET":
		w.Header().Set("X-Happyrpc-Servers", strings.Join(hr.aliveServers(), ","))
	case "POST":
		addr := req.Header.Get("X-Happyrpc-Server")
		if addr == "" {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		hr.putServer(addr)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (hr *HappyRegistry) HandleHTTP(registryPath string) {
	http.Handle(registryPath, hr)
	log.Println("rpc registry path:", registryPath)
}

func HandleHTTP() {
	DefaultHappyRegister.HandleHTTP(defaultPath)
}

func Heartbeat(registry string, addr string, duration time.Duration) {
	if duration == 0 {
		duration = defaultTimeout - time.Duration(1)*time.Minute
	}
	var err error
	err = sendHeartbeat(registry, addr)
	go func() {
		t := time.NewTicker(duration)
		for err == nil {
			<-t.C
			err = sendHeartbeat(registry, addr)
		}
	}()
}

func sendHeartbeat(registry string, addr string) error {
	log.Println(addr, "send heart beat to registry", registry)
	httpClient := &http.Client{}
	req, _ := http.NewRequest("POST", registry, nil)
	req.Header.Set("X-Happyrpc-Server", addr)
	_, err := httpClient.Do(req)
	if err != nil {
		log.Println("rpc server: heart beat err:", err)
		return err
	}
	return nil
}
