// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.ir;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/** The engine-neutral logical plan: a directed acyclic graph of nodes joined by edges. */
public record Plan(int version, String name, List<Node> nodes, List<Edge> edges) {

    public static final int CURRENT_VERSION = 1;

    public Plan {
        Objects.requireNonNull(name, "name");
        nodes = List.copyOf(nodes);
        edges = List.copyOf(edges);
    }

    public Node node(String id) {
        return nodes.stream().filter(n -> n.id().equals(id)).findFirst()
                .orElseThrow(() -> new PlanException("Unknown node: " + id));
    }

    /** The single edge that feeds the given input port of a node, if there is one. */
    public Optional<Edge> inputEdge(String nodeId, String port) {
        return edges.stream().filter(e -> e.to().equals(nodeId) && e.toPort().equals(port)).findFirst();
    }

    public List<Edge> outgoing(String nodeId) {
        return edges.stream().filter(e -> e.from().equals(nodeId)).toList();
    }

    public List<Node.Sink> sinks() {
        return nodes.stream().filter(n -> n instanceof Node.Sink).map(n -> (Node.Sink) n).toList();
    }

    /** Input port names a node type requires. */
    public static List<String> inputPorts(Node node) {
        return switch (node) {
            case Node.CsvSource s -> List.of();
            case Node.TableSource s -> List.of();
            case Node.KafkaSource s -> List.of();
            case Node.RowGenerator s -> List.of();
            case Node.Join j -> List.of(Edge.LEFT, Edge.RIGHT);
            case Node.Append a -> List.of(Edge.HEAD, Edge.TAIL);
            case Node.StreamLookup l -> List.of(Edge.IN, Edge.LOOKUP);
            default -> List.of(Edge.IN);
        };
    }

    /** Output port names a node type offers. */
    public static List<String> outputPorts(Node node) {
        return switch (node) {
            case Node.Sink s -> List.of();
            case Node.Filter f -> List.of(Edge.TRUE, Edge.FALSE);
            case Node.Switch sw -> {
                List<String> ports = new ArrayList<>();
                sw.targets().forEach(t -> ports.add(Edge.CASE_PREFIX + t));
                if (sw.defaultTarget() != null) {
                    ports.add(Edge.DEFAULT);
                }
                yield ports;
            }
            default -> List.of(Edge.OUT);
        };
    }

    /** Nodes ordered so that every node comes after the nodes that feed it. */
    public List<Node> topologicalOrder() {
        Map<String, Integer> indegree = new LinkedHashMap<>();
        for (Node n : nodes) {
            indegree.put(n.id(), 0);
        }
        for (Edge e : edges) {
            indegree.merge(e.to(), 1, Integer::sum);
        }
        Deque<String> ready = new ArrayDeque<>();
        indegree.forEach((id, d) -> {
            if (d == 0) {
                ready.add(id);
            }
        });
        Map<String, Node> byId = new HashMap<>();
        nodes.forEach(n -> byId.put(n.id(), n));
        List<Node> order = new ArrayList<>();
        while (!ready.isEmpty()) {
            String id = ready.poll();
            order.add(byId.get(id));
            for (Edge e : outgoing(id)) {
                if (indegree.merge(e.to(), -1, Integer::sum) == 0) {
                    ready.add(e.to());
                }
            }
        }
        if (order.size() != nodes.size()) {
            throw new PlanException("The plan has a cycle");
        }
        return order;
    }

    /** Checks structure only. Schema checks happen in {@link SchemaInference}. */
    public void validate() {
        if (version != CURRENT_VERSION) {
            throw new PlanException("Unsupported plan version " + version + ", expected " + CURRENT_VERSION);
        }
        Set<String> ids = new HashSet<>();
        for (Node n : nodes) {
            if (!ids.add(n.id())) {
                throw new PlanException("Duplicate node id: " + n.id());
            }
        }
        for (Edge e : edges) {
            Node from = nodeOrFail(e.from());
            Node to = nodeOrFail(e.to());
            if (!outputPorts(from).contains(e.fromPort())) {
                throw new PlanException("Node " + e.from() + " has no output port '" + e.fromPort() + "'");
            }
            if (!inputPorts(to).contains(e.toPort())) {
                throw new PlanException("Node " + e.to() + " has no input port '" + e.toPort() + "'");
            }
        }
        for (Node n : nodes) {
            for (String port : inputPorts(n)) {
                long count = edges.stream().filter(e -> e.to().equals(n.id()) && e.toPort().equals(port)).count();
                if (count != 1) {
                    throw new PlanException("Node " + n.id() + " needs exactly one input on port '" + port
                            + "' but has " + count);
                }
            }
        }
        if (sinks().isEmpty()) {
            throw new PlanException("The plan has no sink");
        }
        topologicalOrder();
    }

    private Node nodeOrFail(String id) {
        return nodes.stream().filter(n -> n.id().equals(id)).findFirst()
                .orElseThrow(() -> new PlanException("Edge refers to unknown node: " + id));
    }
}
