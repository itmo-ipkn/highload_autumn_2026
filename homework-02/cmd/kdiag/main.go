// Command kdiag prints a diagnostic snapshot of the hw2 Kafka cluster:
// brokers with the addresses they advertise, partition leaders, replicas,
// ISR, topic configs and high watermarks.
//
// It works from the host (default seeds localhost:19092..19094) and from
// inside the compose network (KAFKA_BROKERS=kafka-1:9092,...). Since the
// client bootstraps from a seed and then connects to the advertised address
// of every partition leader, a successful run proves that advertised.listeners
// are reachable from where kdiag runs.
//
// With -probe-autocreate it additionally asks the brokers to auto-create a
// throw-away topic and checks that they refuse.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const defaultBrokers = "localhost:19092,localhost:19093,localhost:19094"

func main() {
	brokers := flag.String("brokers", envOr("KAFKA_BROKERS", defaultBrokers), "comma-separated seed brokers (env KAFKA_BROKERS)")
	topicsFlag := flag.String("topics", "events,events.dlt", "comma-separated topics to describe")
	timeout := flag.Duration("timeout", 15*time.Second, "overall timeout")
	probe := flag.Bool("probe-autocreate", false, "check that brokers refuse to auto-create topics")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	if err := run(ctx, splitList(*brokers), splitList(*topicsFlag), *probe); err != nil {
		fmt.Fprintln(os.Stderr, "kdiag:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, seeds, topics []string, probe bool) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(seeds...))
	if err != nil {
		return fmt.Errorf("create client: %w", err)
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)

	fmt.Printf("seeds: %s\n", strings.Join(seeds, ","))

	md, err := adm.Metadata(ctx, topics...)
	if err != nil {
		return fmt.Errorf("metadata: %w", err)
	}
	fmt.Printf("cluster: %s\n\nbrokers (as advertised to this client):\n", md.Cluster)
	for _, b := range md.Brokers {
		fmt.Printf("  node %d  %s:%d\n", b.NodeID, b.Host, b.Port)
	}

	configs, err := adm.DescribeTopicConfigs(ctx, topics...)
	if err != nil {
		return fmt.Errorf("describe topic configs: %w", err)
	}
	minISR := map[string]string{}
	for _, rc := range configs {
		for _, c := range rc.Configs {
			if c.Key == "min.insync.replicas" {
				minISR[rc.Name] = fmt.Sprintf("%s (%s)", c.MaybeValue(), c.Source)
			}
		}
	}

	ends, err := adm.ListEndOffsets(ctx, topics...)
	if err != nil {
		return fmt.Errorf("list end offsets: %w", err)
	}

	var problems []string
	for _, topic := range topics {
		td, ok := md.Topics[topic]
		if !ok {
			problems = append(problems, topic+": not in metadata")
			continue
		}
		if td.Err != nil {
			problems = append(problems, fmt.Sprintf("%s: %v", topic, td.Err))
			continue
		}
		fmt.Printf("\ntopic %s  partitions=%d  rf=%d  min.insync.replicas=%s\n",
			topic, len(td.Partitions), td.Partitions.NumReplicas(), minISR[topic])

		tw := tabwriter.NewWriter(os.Stdout, 2, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "  partition\tleader\tepoch\treplicas\tisr\toffline\thigh watermark\t")
		for _, p := range td.Partitions.Sorted() {
			hw := "?"
			if lo, ok := ends.Lookup(topic, p.Partition); ok && lo.Err == nil {
				hw = fmt.Sprint(lo.Offset)
			}
			fmt.Fprintf(tw, "  %d\t%d\t%d\t%v\t%v\t%v\t%s\t\n",
				p.Partition, p.Leader, p.LeaderEpoch, p.Replicas, p.ISR, p.OfflineReplicas, hw)
			if p.Err != nil {
				problems = append(problems, fmt.Sprintf("%s/%d: %v", topic, p.Partition, p.Err))
			}
		}
		tw.Flush()
	}

	if probe {
		if err := probeAutoCreate(ctx, seeds, adm); err != nil {
			problems = append(problems, err.Error())
		}
	}

	if len(problems) > 0 {
		return fmt.Errorf("problems:\n  %s", strings.Join(problems, "\n  "))
	}
	return nil
}

// probeAutoCreate sends a metadata request with allow_auto_topic_creation=true
// (via a produce to a non-existent topic) and then checks that the topic still
// does not exist. Without AllowAutoTopicCreation the client would never ask the
// broker to create it, and the probe would prove nothing.
func probeAutoCreate(ctx context.Context, seeds []string, adm *kadm.Client) error {
	topic := fmt.Sprintf("hw2-autocreate-probe-%d", time.Now().Unix())
	fmt.Printf("\nauto-create probe: producing to %q with AllowAutoTopicCreation\n", topic)

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(seeds...),
		kgo.AllowAutoTopicCreation(),
		kgo.RecordDeliveryTimeout(5*time.Second),
		kgo.UnknownTopicRetries(2),
	)
	if err != nil {
		return fmt.Errorf("probe client: %w", err)
	}
	defer cl.Close()

	pctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	produceErr := cl.ProduceSync(pctx, &kgo.Record{Topic: topic, Value: []byte("probe")}).FirstErr()
	fmt.Printf("  produce result: %v\n", produceErr)

	md, err := adm.Metadata(ctx, topic)
	if err != nil {
		return fmt.Errorf("probe metadata: %w", err)
	}
	td, exists := md.Topics[topic]
	switch {
	case produceErr == nil:
		return fmt.Errorf("auto-create probe: produce to %s succeeded, topic was auto-created", topic)
	case exists && td.Err == nil:
		return fmt.Errorf("auto-create probe: topic %s exists after the probe", topic)
	case exists && !errors.Is(td.Err, kerr.UnknownTopicOrPartition):
		return fmt.Errorf("auto-create probe: unexpected metadata error for %s: %v", topic, td.Err)
	}
	fmt.Println("  topic was not created: auto-creation is disabled")
	return nil
}

func splitList(s string) []string {
	parts := strings.Split(s, ",")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return slices.DeleteFunc(parts, func(p string) bool { return p == "" })
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
