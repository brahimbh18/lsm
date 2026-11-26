// Command lsm-certs creates the certificates of a TLS-enabled cluster: a
// private certificate authority (CA) and one certificate per node.
//
//	lsm-certs --dir certs --nodes 1,2,3,4 --hosts 10.0.0.1,10.0.0.2,10.0.0.3,10.0.0.4,localhost
//
// writes certs/ca.pem, certs/ca-key.pem and certs/node-<id>.pem with
// certs/node-<id>-key.pem. Copy ca.pem and a node's two files to that
// node. Keep ca-key.pem private (off the nodes if possible): it can issue
// certificates the cluster trusts. Run again with the same --dir and new
// --nodes to issue certificates for added nodes from the existing CA.
//
// --hosts are the names and IPs clients use to reach nodes; clients that
// check host names (redis-cli --tls --cacert certs/ca.pem) need them. Nodes
// trust each other by CA alone.
package main

import (
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"lsm/internal/tlsutil"
)

func main() {
	dir := flag.String("dir", "certs", "output directory")
	nodes := flag.String("nodes", "", "comma-separated node IDs to issue certificates for")
	hosts := flag.String("hosts", "localhost,127.0.0.1", "comma-separated host names and IPs put in every node certificate")
	days := flag.Int("days", 825, "certificate validity in days")
	flag.Parse()
	if *nodes == "" {
		log.Fatal("--nodes is required, for example --nodes 1,2,3")
	}
	valid := time.Duration(*days) * 24 * time.Hour
	caFile, caKeyFile := filepath.Join(*dir, "ca.pem"), filepath.Join(*dir, "ca-key.pem")

	ca, err := tlsutil.LoadCA(caFile, caKeyFile)
	switch {
	case err == nil:
		log.Printf("using the existing CA in %s", *dir)
	case errors.Is(err, os.ErrNotExist):
		if ca, err = tlsutil.NewCA("lsm cluster CA", valid); err != nil {
			log.Fatal(err)
		}
		key, err := ca.EncodeKey()
		if err == nil {
			err = os.MkdirAll(*dir, 0o755)
		}
		if err == nil {
			err = errors.Join(os.WriteFile(caFile, ca.PEM, 0o644), os.WriteFile(caKeyFile, key, 0o600))
		}
		if err != nil {
			log.Fatal(err)
		}
		log.Printf("created a new CA: %s (keep %s private)", caFile, caKeyFile)
	default:
		log.Fatal(err)
	}
	for _, id := range strings.Split(*nodes, ",") {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		_, certFile, keyFile, err := tlsutil.WriteNode(*dir, ca, "node-"+id, strings.Split(*hosts, ","), valid)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("node %s: %s %s\n", id, certFile, keyFile)
	}
}
