// Command cerberusctl is the command-line client.
//
//	cerberusctl -addrs 127.0.0.1:7001,127.0.0.1:7002 put greeting hello
//	cerberusctl get greeting
//	cerberusctl status
//	cerberusctl add 4 127.0.0.1:7004      # add a learner, wait for it to catch up, promote it
//	cerberusctl remove 1
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/kelyonn/cerberus/client"
)

const usage = `usage: cerberusctl [-addrs a,b,c] [-timeout 10s] <command> [args]

  put <key> <value>              replicate a write
  get <key>                      linearizable read
  del <key>                      delete a key
  cas <key> <expected> <new>     compare-and-swap ("" expects the key to be absent)
  status                         every node's role, term and indices
  members                        the current configuration
  add <id> <addr>                add a server: as a learner, wait for it to catch up, then promote
  promote <id>                   promote a learner to voter
  remove <id>                    remove a server
`

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "cerberusctl:", err)
		os.Exit(1)
	}
}

func run() error {
	addrs := flag.String("addrs", "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003", "comma-separated node addresses")
	timeout := flag.Duration("timeout", 10*time.Second, "overall operation timeout")
	flag.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		flag.Usage()
		return fmt.Errorf("missing command")
	}

	list := strings.Split(*addrs, ",")
	c, err := client.New(list)
	if err != nil {
		return err
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	need := func(n int) error {
		if len(args)-1 != n {
			return fmt.Errorf("%s takes %d argument(s)", args[0], n)
		}
		return nil
	}

	switch args[0] {
	case "put":
		if err := need(2); err != nil {
			return err
		}
		if err := c.Put(ctx, args[1], []byte(args[2])); err != nil {
			return err
		}
		fmt.Println("OK")
	case "get":
		if err := need(1); err != nil {
			return err
		}
		v, found, err := c.Get(ctx, args[1])
		if err != nil {
			return err
		}
		if !found {
			fmt.Println("(not found)")
			os.Exit(2)
		}
		fmt.Println(string(v))
	case "del":
		if err := need(1); err != nil {
			return err
		}
		existed, err := c.Delete(ctx, args[1])
		if err != nil {
			return err
		}
		fmt.Println("OK", map[bool]string{true: "(deleted)", false: "(did not exist)"}[existed])
	case "cas":
		if err := need(3); err != nil {
			return err
		}
		var res client.CASResult
		if args[2] == "" {
			res, err = c.CASAbsent(ctx, args[1], []byte(args[3]))
		} else {
			res, err = c.CAS(ctx, args[1], []byte(args[2]), []byte(args[3]))
		}
		if err != nil {
			return err
		}
		if !res.Swapped {
			fmt.Printf("FAILED (current value: %q)\n", res.Current)
			os.Exit(3)
		}
		fmt.Println("OK")
	case "status", "members":
		return status(ctx, c, list, args[0] == "members")
	case "add":
		if err := need(2); err != nil {
			return err
		}
		return add(ctx, c, args[1], args[2])
	case "promote", "remove":
		if err := need(1); err != nil {
			return err
		}
		id, err := strconv.ParseUint(args[1], 10, 64)
		if err != nil {
			return fmt.Errorf("bad node id %q", args[1])
		}
		if err := c.Conf(ctx, args[0], id, ""); err != nil {
			return err
		}
		fmt.Println("OK")
	default:
		flag.Usage()
		return fmt.Errorf("unknown command %q", args[0])
	}
	return nil
}

func status(ctx context.Context, c *client.Client, addrs []string, membersOnly bool) error {
	// Ask each configured node, plus any the cluster tells us about.
	seen := map[string]bool{}
	queue := slices.Clone(addrs)
	for len(queue) > 0 {
		a := queue[0]
		queue = queue[1:]
		if seen[a] {
			continue
		}
		seen[a] = true
		cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		st, err := c.Status(cctx, a)
		cancel()
		if err != nil {
			fmt.Printf("%-22s unreachable\n", a)
			continue
		}
		if membersOnly {
			fmt.Printf("voters=%v learners=%v (per node %d)\n", st.Voters, st.Learners, st.ID)
			return nil
		}
		fmt.Printf("%-22s node=%d %-9s term=%-4d leader=%d commit=%d applied=%d last=%d snap=%d keys=%d voters=%v learners=%v\n",
			a, st.ID, st.Role, st.Term, st.Lead, st.Commit, st.Applied, st.LastIndex, st.SnapIndex, st.Keys, st.Voters, st.Learners)
		for _, na := range st.Addrs {
			queue = append(queue, na)
		}
	}
	return nil
}

// add runs the two-step join: learner first, promote once it has caught up.
func add(ctx context.Context, c *client.Client, idStr, addr string) error {
	id, err := strconv.ParseUint(idStr, 10, 64)
	if err != nil || id == 0 {
		return fmt.Errorf("bad node id %q", idStr)
	}
	if err := c.Conf(ctx, "add", id, addr); err != nil && !strings.Contains(err.Error(), "already a member") {
		return fmt.Errorf("adding learner: %w", err)
	}
	fmt.Printf("node %d added as a learner; waiting for it to catch up...\n", id)
	for {
		err := c.Conf(ctx, "promote", id, "")
		if err == nil {
			fmt.Printf("node %d promoted to voter\n", id)
			return nil
		}
		if ctx.Err() != nil {
			return fmt.Errorf("promoting: %w (is `cerberusd -join` running on %s?)", err, addr)
		}
		select {
		case <-time.After(300 * time.Millisecond):
		case <-ctx.Done():
		}
	}
}
