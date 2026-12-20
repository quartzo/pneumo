package tower

import (
	"fmt"
	"os"
	"sort"
	"time"

	"github.com/BurntSushi/toml"
)

// Duration decodes TOML strings such as "5s" into time.Duration.
type Duration struct{ time.Duration }

func (d *Duration) UnmarshalText(text []byte) error {
	v, err := time.ParseDuration(string(text))
	if err != nil {
		return err
	}
	d.Duration = v
	return nil
}

type TLSConfig struct {
	CertFile string `toml:"cert_file"`
	KeyFile  string `toml:"key_file"`
	CAFile   string `toml:"ca_file"`
}

type PeerConfig struct {
	NodeID string `toml:"node_id"`
	Addr   string `toml:"addr"`
}

type SupervisorConfig struct {
	ID          string   `toml:"id"`
	Parent      string   `toml:"parent"` // empty for the single root supervisor
	Order       int      `toml:"order"`
	Strategy    string   `toml:"strategy"`
	MaxRestarts *int     `toml:"max_restarts"`
	Window      Duration `toml:"window"`
}

func (s SupervisorConfig) RestartLimit() int {
	if s.MaxRestarts == nil {
		return 5
	}
	return *s.MaxRestarts
}

type ActorConfig struct {
	ID         string         `toml:"id"`
	Type       string         `toml:"type"`
	DependsOn  []string       `toml:"depends_on"`
	Instances  int            `toml:"instances"`
	Node       string         `toml:"node"`
	Supervisor string         `toml:"supervisor"`
	Order      int            `toml:"order"`
	Params     toml.Primitive `toml:"params"`
}

// InstanceIDs expands a declaration into well-known actor names. A single
// instance keeps the declaration name; multiple instances become id-0, id-1,
// ... These are registry aliases, not the numeric runtime ActorID.
func (a ActorConfig) InstanceIDs() []string {
	if a.Instances <= 1 {
		return []string{a.ID}
	}
	out := make([]string, a.Instances)
	for i := range out {
		out[i] = fmt.Sprintf("%s-%d", a.ID, i)
	}
	return out
}

type Config struct {
	NodeID       string             `toml:"node_id"`
	ListenAddr   string             `toml:"listen_addr"`
	MetricsAddr  string             `toml:"metrics_addr"`
	Peers        []PeerConfig       `toml:"peers"`
	TLS          TLSConfig          `toml:"tls"`
	Supervisors  []SupervisorConfig `toml:"supervisor"`
	Actors       []ActorConfig      `toml:"actor"`
	DrainTimeout Duration           `toml:"drain_timeout"`
	BootTimeout  Duration           `toml:"boot_timeout"`
}

func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseConfig(string(data))
}

func ParseConfig(data string) (*Config, error) {
	var cfg Config
	if _, err := toml.Decode(data, &cfg); err != nil {
		return nil, fmt.Errorf("tower: decode config: %w", err)
	}
	cfg.applyDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Config) applyDefaults() {
	if c.ListenAddr == "" {
		c.ListenAddr = DefaultListenAddr
	}
	for i := range c.Actors {
		if c.Actors[i].Instances == 0 {
			c.Actors[i].Instances = 1
		}
		if c.Actors[i].Node == "" {
			c.Actors[i].Node = c.NodeID
		}
	}
	for i := range c.Supervisors {
		if c.Supervisors[i].Strategy == "" {
			c.Supervisors[i].Strategy = StrategyOneForOne
		}
		if c.Supervisors[i].Window.Duration == 0 {
			c.Supervisors[i].Window.Duration = 30 * time.Second
		}
	}
	if c.DrainTimeout.Duration == 0 {
		c.DrainTimeout.Duration = 5 * time.Second
	}
	if c.BootTimeout.Duration == 0 {
		c.BootTimeout.Duration = 30 * time.Second
	}
}

// DefaultListenAddr is the node actor-transport listener used when listen_addr
// is omitted. One host runtime uses this loopback port by default.
const DefaultListenAddr = "127.0.0.1:9000"

const (
	StrategyOneForOne  = "one_for_one"
	StrategyRestForOne = "rest_for_one"
	StrategyOneForAll  = "one_for_all"
)

func (c *Config) validate() error {
	if c.NodeID == "" {
		return fmt.Errorf("tower: node_id is required")
	}
	if c.ListenAddr == "" {
		return fmt.Errorf("tower: listen_addr is required")
	}
	if c.MetricsAddr == "" {
		return fmt.Errorf("tower: metrics_addr is required")
	}
	if c.DrainTimeout.Duration < 0 || c.BootTimeout.Duration < 0 {
		return fmt.Errorf("tower: timeouts must not be negative")
	}

	peers := make(map[string]bool, len(c.Peers))
	for _, p := range c.Peers {
		if p.NodeID == "" || p.Addr == "" {
			return fmt.Errorf("tower: peer requires node_id and addr")
		}
		if p.NodeID == c.NodeID {
			return fmt.Errorf("tower: peer %q is this node", p.NodeID)
		}
		if peers[p.NodeID] {
			return fmt.Errorf("tower: duplicate peer %q", p.NodeID)
		}
		peers[p.NodeID] = true
	}

	supervisors := make(map[string]SupervisorConfig, len(c.Supervisors))
	for _, s := range c.Supervisors {
		if s.ID == "" {
			return fmt.Errorf("tower: supervisor id is required")
		}
		if supervisors[s.ID].ID != "" {
			return fmt.Errorf("tower: duplicate supervisor %q", s.ID)
		}
		if s.Strategy != StrategyOneForOne && s.Strategy != StrategyRestForOne && s.Strategy != StrategyOneForAll {
			return fmt.Errorf("tower: supervisor %q has invalid strategy %q", s.ID, s.Strategy)
		}
		if s.RestartLimit() < 0 {
			return fmt.Errorf("tower: supervisor %q has negative max_restarts", s.ID)
		}
		if s.Window.Duration <= 0 {
			return fmt.Errorf("tower: supervisor %q has invalid window", s.ID)
		}
		supervisors[s.ID] = s
	}

	decls := make(map[string]ActorConfig, len(c.Actors))
	allIDs := make(map[string]bool)
	for _, a := range c.Actors {
		if a.ID == "" || a.Type == "" {
			return fmt.Errorf("tower: actor requires id and type")
		}
		if a.Instances < 1 {
			return fmt.Errorf("tower: actor %q has invalid instances", a.ID)
		}
		if _, dup := decls[a.ID]; dup {
			return fmt.Errorf("tower: duplicate actor declaration %q", a.ID)
		}
		if a.ID == towerActorName {
			return fmt.Errorf("tower: actor name %q is reserved for the Tower system actor", a.ID)
		}
		decls[a.ID] = a
		for _, id := range a.InstanceIDs() {
			if allIDs[id] {
				return fmt.Errorf("tower: duplicate actor id %q", id)
			}
			allIDs[id] = true
		}
	}

	for _, a := range c.Actors {
		local := a.Node == c.NodeID
		if local {
			if a.Supervisor == "" {
				return fmt.Errorf("tower: local actor %q requires supervisor", a.ID)
			}
			if _, ok := supervisors[a.Supervisor]; !ok {
				return fmt.Errorf("tower: actor %q references unknown supervisor %q", a.ID, a.Supervisor)
			}
		} else if !peers[a.Node] {
			return fmt.Errorf("tower: actor %q targets node %q which is not a configured peer", a.ID, a.Node)
		}
		for _, dep := range a.DependsOn {
			if _, ok := decls[dep]; !ok {
				return fmt.Errorf("tower: actor %q depends on unknown actor %q", a.ID, dep)
			}
		}
	}
	if err := checkCycles(c.Actors); err != nil {
		return err
	}
	if err := c.validateHierarchy(); err != nil {
		return err
	}
	return nil
}

type childRef struct {
	name  string
	order int
	isSup bool
	supID string
}

// validateHierarchy checks the supervisor tree, child ordering and that every
// local depends_on is started before its dependents.
func (c *Config) validateHierarchy() error {
	sups := make(map[string]SupervisorConfig, len(c.Supervisors))
	for _, s := range c.Supervisors {
		sups[s.ID] = s
	}
	roots := 0
	for _, s := range c.Supervisors {
		if s.Parent == "" {
			roots++
			continue
		}
		if s.Parent == s.ID {
			return fmt.Errorf("tower: supervisor %q cannot be its own parent", s.ID)
		}
		if _, ok := sups[s.Parent]; !ok {
			return fmt.Errorf("tower: supervisor %q references unknown parent %q", s.ID, s.Parent)
		}
	}
	localActors := 0
	for _, a := range c.Actors {
		if a.Node == c.NodeID {
			if _, ok := sups[a.Supervisor]; !ok {
				return fmt.Errorf("tower: actor %q references unknown supervisor %q", a.ID, a.Supervisor)
			}
			localActors++
		}
	}
	if len(sups) == 0 {
		if localActors > 0 {
			return fmt.Errorf("tower: local actors require a supervisor tree")
		}
		return nil
	}
	if roots == 0 {
		return fmt.Errorf("tower: at least one root supervisor is required")
	}
	// Parent cycles (checked independently from the root count so the error is
	// explicit rather than an orphan root).
	state := make(map[string]int, len(sups))
	var visit func(string) error
	visit = func(id string) error {
		switch state[id] {
		case 1:
			return fmt.Errorf("tower: supervisor hierarchy cycle involving %q", id)
		case 2:
			return nil
		}
		state[id] = 1
		if p := sups[id].Parent; p != "" {
			if err := visit(p); err != nil {
				return err
			}
		}
		state[id] = 2
		return nil
	}
	for id := range sups {
		if err := visit(id); err != nil {
			return err
		}
	}

	children := make(map[string][]childRef, len(sups))
	for _, s := range c.Supervisors {
		if s.Parent != "" {
			children[s.Parent] = append(children[s.Parent], childRef{name: s.ID, order: s.Order, isSup: true, supID: s.ID})
		}
	}
	for _, a := range c.Actors {
		if a.Node != c.NodeID {
			continue
		}
		for _, name := range a.InstanceIDs() {
			children[a.Supervisor] = append(children[a.Supervisor], childRef{name: name, order: a.Order})
		}
	}
	for parent, list := range children {
		sort.Slice(list, func(i, j int) bool {
			if list[i].order != list[j].order {
				return list[i].order < list[j].order
			}
			return list[i].name < list[j].name
		})
		for i := 1; i < len(list); i++ {
			if list[i].name == list[i-1].name {
				return fmt.Errorf("tower: supervisor %q has duplicate child name %q", parent, list[i].name)
			}
		}
		children[parent] = list
	}

	// Each root supervisor is an independent application. Compute the startup
	// position and owning application of every local actor by walking each
	// root subtree.
	position := make(map[string]int)
	actorApp := make(map[string]string)
	seq := 0
	var walk func(supID, appID string)
	walk = func(supID, appID string) {
		for _, child := range children[supID] {
			if child.isSup {
				walk(child.supID, appID)
				continue
			}
			position[child.name] = seq
			actorApp[child.name] = appID
			seq++
		}
	}
	for _, s := range c.Supervisors {
		if s.Parent == "" {
			walk(s.ID, s.ID)
		}
	}

	decls := make(map[string]ActorConfig, len(c.Actors))
	for _, a := range c.Actors {
		decls[a.ID] = a
	}
	for _, a := range c.Actors {
		if a.Node != c.NodeID {
			continue
		}
		for _, name := range a.InstanceIDs() {
			for _, depName := range a.DependsOn {
				dep := decls[depName]
				if dep.Node != c.NodeID {
					continue // remote dependency: satisfied asynchronously by name
				}
				for _, depInstance := range dep.InstanceIDs() {
					if actorApp[depInstance] != actorApp[name] {
						return fmt.Errorf("tower: actor %q depends on %q from another application; applications must be independent", name, depInstance)
					}
					if position[depInstance] >= position[name] {
						return fmt.Errorf("tower: actor %q depends on %q but is ordered before it; adjust order/parent", name, depInstance)
					}
				}
			}
		}
	}
	return nil
}

func checkCycles(actors []ActorConfig) error {
	deps := make(map[string][]string, len(actors))
	for _, a := range actors {
		deps[a.ID] = a.DependsOn
	}
	const (
		unvisited = 0
		visiting  = 1
		done      = 2
	)
	state := make(map[string]int, len(actors))
	var visit func(string) error
	visit = func(id string) error {
		switch state[id] {
		case visiting:
			return fmt.Errorf("tower: dependency cycle involving %q", id)
		case done:
			return nil
		}
		state[id] = visiting
		for _, dep := range deps[id] {
			if err := visit(dep); err != nil {
				return err
			}
		}
		state[id] = done
		return nil
	}
	for id := range deps {
		if err := visit(id); err != nil {
			return err
		}
	}
	return nil
}

// PeerMap returns node ID to QUIC address.
func (c *Config) PeerMap() map[string]string {
	out := make(map[string]string, len(c.Peers))
	for _, p := range c.Peers {
		out[p.NodeID] = p.Addr
	}
	return out
}
