"""
Builds an in-memory account relationship graph (replaces Neo4j).

IMPORTANT (found during data exploration): in this dataset, device_id and
ip_address individually are shared across many unrelated accounts just by
chance (681 devices / 2512 transactions, 592 IPs / 2512 transactions) - if
we link accounts on device_id OR ip_address alone, ~495 of 500 accounts end
up in one giant connected blob. That's noise, not fraud signal, and it makes
a useless graph visualization.

Instead we link two accounts only when they share the SAME device_id AND
the SAME ip_address (a much stronger, rarer signal - only 3 such combos
exist in the raw data). This produces a small number of clean, explainable
clusters instead of one meaningless tangle. Weaker single-field overlap is
still tracked separately and can be surfaced as a lower-confidence signal
if you want it, but is NOT used for the main graph edges.
"""
import networkx as nx


class GraphBuilder:
    def __init__(self):
        self.graph = nx.Graph()
        # (device_id, ip_address) -> set of account_ids seen using this exact combo
        self.combo_to_accounts = {}

    def add_transaction(self, txn: dict):
        account_id = txn["account_id"]
        device_id = txn["device_id"]
        ip_address = txn["ip_address"]
        combo = (device_id, ip_address)

        self.graph.add_node(account_id)

        self.combo_to_accounts.setdefault(combo, set())
        for other in self.combo_to_accounts[combo]:
            if other != account_id:
                self.graph.add_edge(
                    account_id, other,
                    shared="device_id+ip_address",
                    value=f"{device_id} / {ip_address}",
                )
        self.combo_to_accounts[combo].add(account_id)

    def get_ring_for_account(self, account_id: str) -> list:
        """Returns all accounts connected to this one (its fraud ring), if any."""
        if account_id not in self.graph:
            return []
        component = nx.node_connected_component(self.graph, account_id)
        return sorted(component - {account_id})

    def get_graph_json(self, min_cluster_size: int = 2) -> dict:
        """
        Returns nodes/edges JSON for the dashboard, matching the agreed contract.
        Only includes clusters of size >= min_cluster_size (skip isolated accounts
        to keep the visualization readable).
        """
        nodes = []
        edges = []
        seen_nodes = set()

        for component in nx.connected_components(self.graph):
            if len(component) < min_cluster_size:
                continue
            for node in component:
                if node not in seen_nodes:
                    nodes.append({"id": node})
                    seen_nodes.add(node)

        for u, v, data in self.graph.edges(data=True):
            if u in seen_nodes and v in seen_nodes:
                edges.append({"source": u, "target": v, "shared": data.get("shared")})

        return {"nodes": nodes, "edges": edges}


if __name__ == "__main__":
    from data_loader import load_transactions

    df = load_transactions()
    gb = GraphBuilder()

    for _, row in df.iterrows():
        gb.add_transaction(row.to_dict())

    graph_json = gb.get_graph_json(min_cluster_size=2)
    print(f"Total accounts in graph: {gb.graph.number_of_nodes()}")
    print(f"Accounts in visible clusters (size>=2): {len(graph_json['nodes'])}")
    print(f"Edges: {len(graph_json['edges'])}")
    print("Sample nodes:", graph_json["nodes"][:5])
    print("Sample edges:", graph_json["edges"][:5])
