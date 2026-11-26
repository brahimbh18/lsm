// Command lsm-chaos tests a real cluster: it starts lsm-node processes on
// localhost, runs writers that record every acknowledged write, and keeps
// killing (SIGKILL, no clean shutdown) and restarting random nodes, never
// more than a minority at once. At the end it restarts every node and checks
// that every acknowledged write can be read back with its value.
//
//	go build -o lsm-node ./cmd/lsm-node
//	go run ./cmd/lsm-chaos --binary ./lsm-node --nodes 5 --duration 60s
package main

import (
	"crypto/tls"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"lsm/internal/client"
	"lsm/internal/tlsutil"
)

func main() {
	binary := flag.String("binary", "./lsm-node", "path to the lsm-node binary")
	size := flag.Int("nodes", 3, "cluster size")
	duration := flag.Duration("duration", 30*time.Second, "how long to inject faults")
	writers := flag.Int("writers", 4, "concurrent writers")
	dir := flag.String("dir", "", "data directory (default: a new temporary one)")
	basePort := flag.Int("port", 27000, "first port; node i uses port+i (raft) and port+100+i (clients)")
	seed := flag.Int64("seed", time.Now().UnixNano(), "random seed")
	snapshotEvery := flag.Int("snapshot-every", 500, "passed to lsm-node: small values exercise snapshots constantly")
	splitKeys := flag.Int("split-keys", 2000, "passed to lsm-node: small values exercise shard splits constantly")
	secure := flag.Bool("secure", false, "run the cluster with mutual TLS and a password")
	flag.Parse()

	if *dir == "" {
		var err error
		if *dir, err = os.MkdirTemp("", "lsm-chaos-"); err != nil {
			log.Fatal(err)
		}
	} else if err := os.MkdirAll(*dir, 0o755); err != nil {
		log.Fatal(err)
	}
	random := rand.New(rand.NewSource(*seed))
	log.Printf("chaos: %d nodes, %v, %d writers, seed %d, data in %s", *size, *duration, *writers, *seed, *dir)

	c := &chaosCluster{binary: *binary, dir: *dir, size: *size, procs: map[int]*exec.Cmd{}, snapshotEvery: *snapshotEvery, splitKeys: *splitKeys}
	var raftList, clientList []string
	for i := 1; i <= *size; i++ {
		raftList = append(raftList, fmt.Sprintf("%d=127.0.0.1:%d", i, *basePort+i))
		addr := fmt.Sprintf("127.0.0.1:%d", *basePort+100+i)
		clientList = append(clientList, fmt.Sprintf("%d=%s", i, addr))
		c.clientAddrs = append(c.clientAddrs, addr)
	}
	c.raftList, c.clientList = strings.Join(raftList, ","), strings.Join(clientList, ",")
	if *secure {
		c.setUpSecurity()
	}
	for i := 1; i <= *size; i++ {
		c.start(i)
	}
	defer c.stopAll()

	// Writers: each writes its own keys; a write counts as acknowledged
	// only when the cluster answered +OK.
	var acked sync.Map // key → value
	var ackedCount, unsure atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range *writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cl := c.newClient()
			cl.Timeout = 3 * time.Second
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				key, value := fmt.Sprintf("w%d-%06d", w, n), fmt.Sprintf("v%d", n)
				if err := cl.Set(key, value); err != nil {
					unsure.Add(1) // timed out or unavailable: may or may not exist
					continue
				}
				acked.Store(key, value)
				ackedCount.Add(1)
			}
		}()
	}

	// Faults: kill or restart a node every 0.5-2 s.
	end := time.Now().Add(*duration)
	kills, restarts := 0, 0
	for time.Now().Before(end) {
		time.Sleep(time.Duration(500+random.Intn(1500)) * time.Millisecond)
		down := c.down()
		if len(down) < (*size-1)/2 && random.Intn(3) != 0 {
			victim := c.up()[random.Intn(len(c.up()))]
			c.kill(victim)
			kills++
			log.Printf("chaos: kill -9 node %d (%d acknowledged writes so far)", victim, ackedCount.Load())
		} else if len(down) > 0 {
			node := down[random.Intn(len(down))]
			c.start(node)
			restarts++
			log.Printf("chaos: restart node %d", node)
		}
	}
	close(stop)
	wg.Wait()

	// Recovery: everyone back up, then verify every acknowledged write.
	for _, node := range c.down() {
		c.start(node)
	}
	checker := c.newClient()
	checker.Timeout = 30 * time.Second
	lost, wrong, checked := 0, 0, 0
	acked.Range(func(key, value any) bool {
		checked++
		got, ok, err := checker.Get(key.(string))
		switch {
		case err != nil:
			log.Fatalf("chaos: read %s: %v", key, err)
		case !ok:
			lost++
			log.Printf("chaos: LOST acknowledged write %s", key)
		case got != value.(string):
			wrong++
			log.Printf("chaos: WRONG value for %s: %q, want %q", key, got, value)
		}
		return true
	})
	log.Printf("chaos: %d kills, %d restarts; %d acknowledged writes checked, %d unsure; lost %d, wrong %d",
		kills, restarts, checked, unsure.Load(), lost, wrong)
	if shards, err := checker.Do("SHARDS"); err == nil {
		log.Printf("chaos: %d shards at the end", strings.Count(shards.Text, "\r\n"))
	}
	if lost > 0 || wrong > 0 {
		os.Exit(1)
	}
	log.Printf("chaos: PASS")
}

type chaosCluster struct {
	binary, dir          string
	size                 int
	raftList, clientList string
	clientAddrs          []string
	snapshotEvery        int
	splitKeys            int
	certDir, password    string // set with --secure
	clientTLS            *tls.Config
	mu                   sync.Mutex
	procs                map[int]*exec.Cmd
}

func (c *chaosCluster) start(i int) {
	logFile, err := os.OpenFile(filepath.Join(c.dir, fmt.Sprintf("node%d.log", i)), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		log.Fatal(err)
	}
	cmd := exec.Command(c.binary, "--id", fmt.Sprint(i), "--raft", c.raftList, "--clients", c.clientList,
		"--data-dir", filepath.Join(c.dir, fmt.Sprintf("node%d", i)), "--tick", "20ms",
		"--snapshot-every", fmt.Sprint(c.snapshotEvery), "--split-keys", fmt.Sprint(c.splitKeys))
	if c.certDir != "" {
		cmd.Args = append(cmd.Args, "--tls-ca", filepath.Join(c.certDir, "ca.pem"),
			"--tls-cert", filepath.Join(c.certDir, fmt.Sprintf("node-%d.pem", i)),
			"--tls-key", filepath.Join(c.certDir, fmt.Sprintf("node-%d-key.pem", i)))
		cmd.Env = append(os.Environ(), "LSM_PASSWORD="+c.password)
	}
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		log.Fatalf("start node %d: %v", i, err)
	}
	c.mu.Lock()
	c.procs[i] = cmd
	c.mu.Unlock()
}

// setUpSecurity issues certificates for every node from a new CA and picks
// a password.
func (c *chaosCluster) setUpSecurity() {
	ca, err := tlsutil.NewCA("chaos CA", 24*time.Hour)
	if err != nil {
		log.Fatal(err)
	}
	c.certDir, c.password = filepath.Join(c.dir, "certs"), fmt.Sprintf("chaos-%d", time.Now().UnixNano())
	var caFile string
	for i := 1; i <= c.size; i++ {
		if caFile, _, _, err = tlsutil.WriteNode(c.certDir, ca, fmt.Sprintf("node-%d", i), []string{"127.0.0.1"}, 24*time.Hour); err != nil {
			log.Fatal(err)
		}
	}
	if c.clientTLS, err = tlsutil.ClientConfig(caFile); err != nil {
		log.Fatal(err)
	}
	log.Printf("chaos: mutual TLS and a password enabled")
}

func (c *chaosCluster) newClient() *client.Client {
	cl := client.New(c.clientAddrs...)
	cl.TLS, cl.Password = c.clientTLS, c.password
	return cl
}

func (c *chaosCluster) kill(i int) {
	c.mu.Lock()
	cmd := c.procs[i]
	delete(c.procs, i)
	c.mu.Unlock()
	_ = cmd.Process.Kill() // SIGKILL: no shutdown, unsynced data is lost
	_ = cmd.Wait()
}

func (c *chaosCluster) up() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	var ids []int
	for i := 1; i <= c.size; i++ {
		if c.procs[i] != nil {
			ids = append(ids, i)
		}
	}
	return ids
}

func (c *chaosCluster) down() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	var ids []int
	for i := 1; i <= c.size; i++ {
		if c.procs[i] == nil {
			ids = append(ids, i)
		}
	}
	return ids
}

func (c *chaosCluster) stopAll() {
	for _, i := range c.up() {
		c.mu.Lock()
		cmd := c.procs[i]
		c.mu.Unlock()
		_ = cmd.Process.Signal(os.Interrupt)
		_ = cmd.Wait()
	}
}
