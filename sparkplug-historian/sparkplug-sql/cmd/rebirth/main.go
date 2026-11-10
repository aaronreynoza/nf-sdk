// rebirth sends a Sparkplug B "Node Control/Rebirth" NCMD to one edge
// node, asking it to republish NBIRTH + all DBIRTHs.
//
// Operator tool (v5, DGS 2026-11-10): a node whose DBIRTHs were lost
// (e.g. dropped by the broker while the historian was stalled) keeps
// sending DDATA the historian cannot map to metadata. The historian's
// own "Log Position" retry request only asks for back-history, it does
// NOT trigger a rebirth, so such a node stays dark until someone does
// this. One node per invocation, on purpose: a rebirth of a large node
// is a heavy event for the historian.
//
//	rebirth -node leckie_es [-group normalgw] [-broker tcp://127.0.0.1:1883]
package main

import (
	"bytes"
	"compress/gzip"
	"flag"
	"fmt"
	"os"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	sparkplug "github.com/normalframework/sparkplug-historian/sparkplug_b"
	"google.golang.org/protobuf/proto"
)

func main() {
	broker := flag.String("broker", "tcp://127.0.0.1:1883", "MQTT broker URL")
	group := flag.String("group", "normalgw", "Sparkplug group id")
	node := flag.String("node", "", "Sparkplug edge node id (required)")
	format := flag.String("format", "proto+gzip", "payload format: proto+gzip or proto")
	flag.Parse()
	if *node == "" {
		fmt.Fprintln(os.Stderr, "-node is required")
		os.Exit(2)
	}

	name := "Node Control/Rebirth"
	dt := uint32(11) // Boolean
	ts := uint64(time.Now().UnixMilli())
	msg := &sparkplug.Payload{
		Timestamp: &ts,
		Metrics: []*sparkplug.Payload_Metric{{
			Name:      &name,
			Timestamp: &ts,
			Datatype:  &dt,
			Value:     &sparkplug.Payload_Metric_BooleanValue{BooleanValue: true},
		}},
	}
	bin, err := proto.Marshal(msg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "marshal:", err)
		os.Exit(1)
	}
	if *format == "proto+gzip" {
		var buf bytes.Buffer
		gw := gzip.NewWriter(&buf)
		gw.Write(bin)
		gw.Close()
		bin = buf.Bytes()
	}

	opts := mqtt.NewClientOptions().AddBroker(*broker).
		SetClientID(fmt.Sprintf("rebirth-tool-%d", os.Getpid())).
		SetConnectTimeout(10 * time.Second)
	c := mqtt.NewClient(opts)
	if t := c.Connect(); t.WaitTimeout(15*time.Second) && t.Error() != nil {
		fmt.Fprintln(os.Stderr, "connect:", t.Error())
		os.Exit(1)
	}
	defer c.Disconnect(250)

	topic := fmt.Sprintf("spBv1.0/%s/NCMD/%s", *group, *node)
	t := c.Publish(topic, 1, false, bin)
	if !t.WaitTimeout(15*time.Second) || t.Error() != nil {
		fmt.Fprintln(os.Stderr, "publish failed:", t.Error())
		os.Exit(1)
	}
	fmt.Printf("sent %s to %s (%d bytes, %s)\n", name, topic, len(bin), *format)
}
