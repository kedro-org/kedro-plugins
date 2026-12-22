from __future__ import annotations

from kedro.io import DataCatalog, MemoryDataset
from kedro.pipeline import GroupedNodes, Pipeline

try:
    from kedro.io import CatalogProtocol
except ImportError:  # pragma: no cover
    pass


def _is_memory_dataset(catalog, dataset_name: str) -> bool:
    """Return whether a dataset is a MemoryDataset or not."""
    return dataset_name not in catalog or isinstance(
        catalog.get(dataset_name), MemoryDataset
    )


def get_memory_datasets(
    catalog: CatalogProtocol | DataCatalog, pipeline: Pipeline
) -> set[str]:
    """Gather all datasets in the pipeline that are of type MemoryDataset, excluding 'parameters'."""
    return {
        dataset_name
        for dataset_name in pipeline.datasets()
        if _is_memory_dataset(catalog, dataset_name)
    }


def create_adjacency_list(
    catalog: CatalogProtocol | DataCatalog, pipeline: Pipeline
) -> tuple[dict[str, set], dict[str, set]]:
    """
    Builds adjacency list (adj_list) to search connected components - undirected graph,
    and adjacency list (parent_to_children) to retrieve connections between new components
    using on initial kedro topological sort - directed graph.
    """
    memory_datasets = get_memory_datasets(catalog, pipeline)

    adj_list: dict[str, set] = {node.name: set() for node in pipeline.nodes}
    parent_to_children: dict[str, set] = {node.name: set() for node in pipeline.nodes}
    output_to_node = {
        node_output: node for node in pipeline.nodes for node_output in node.outputs
    }

    for node in pipeline.nodes:
        for node_input in node.inputs:
            if node_input in output_to_node:
                parent_to_children[output_to_node[node_input].name].add(node.name)
                if node_input in memory_datasets:
                    adj_list[node.name].add(output_to_node[node_input].name)
                    adj_list[output_to_node[node_input].name].add(node.name)

    return adj_list, parent_to_children


def _merge_dependent_components(
    con_components: dict[str, int], parent_to_children: dict[str, set]
) -> None:
    """
    Merge components that depend on each other, in place.

    Two components can depend on each other through non-memory datasets, e.g.
    A -> memory -> B with A -> file -> C -> file -> B puts A and B together and
    leaves C both after and before them. Such components can only run as one
    task, so every component on a dependency cycle is merged into one.
    Reachability is worked out per component, which is fine for the small
    group graphs a pipeline has.
    """
    edges: dict[int, set[int]] = {
        component: set() for component in con_components.values()
    }
    for parent, children in parent_to_children.items():
        for child in children:
            if con_components[parent] != con_components[child]:
                edges[con_components[parent]].add(con_components[child])

    reachable: dict[int, set[int]] = {}
    for start in edges:
        seen: set[int] = set()
        stack = [start]
        while stack:
            for nxt in edges[stack.pop()]:
                if nxt not in seen:
                    seen.add(nxt)
                    stack.append(nxt)
        reachable[start] = seen

    merged_into = {
        component: min(
            {component}
            | {other for other in reachable[component] if component in reachable[other]}
        )
        for component in edges
    }
    for node_name, component in con_components.items():
        con_components[node_name] = merged_into[component]


def group_memory_nodes(
    catalog: CatalogProtocol | DataCatalog, pipeline: Pipeline
) -> list[GroupedNodes]:
    """
    Nodes that are connected through MemoryDatasets cannot be distributed across
    multiple machines, e.g. be in different Kubernetes pods. This function
    groups nodes that are connected through MemoryDatasets in the pipeline
    together. Essentially, this computes connected components over the graph of
    nodes connected by MemoryDatasets.
    """
    # Creating adjacency list
    adj_list, parent_to_children = create_adjacency_list(catalog, pipeline)

    con_components: dict[str, int] = {node.name: -1 for node in pipeline.nodes}

    # Searching connected components
    def dfs(cur_node_name: str, component: int) -> None:
        if con_components[cur_node_name] != -1:
            return

        con_components[cur_node_name] = component
        for next_node_name in adj_list[cur_node_name]:
            dfs(next_node_name, component)

    cur_component = 0
    for node_name in adj_list.keys():
        if con_components[node_name] == -1:
            dfs(node_name, cur_component)
            cur_component += 1

    _merge_dependent_components(con_components, parent_to_children)

    # Join nodes based on connected components
    groups_by_component: dict[int, list[str]] = {}
    for node_name, component in con_components.items():
        groups_by_component.setdefault(component, []).append(node_name)
    groups = list(groups_by_component.values())

    old_name_to_group = {}
    grouped_by_memory: dict[str, GroupedNodes] = {}

    for group in groups:
        group_name = "_".join(group)
        for node_name in group:
            old_name_to_group[node_name] = group_name

        grouped_by_memory[group_name] = GroupedNodes(
            name=group_name,
            type="nodes",
            nodes=group,
            dependencies=[],
        )

    # Compute dependencies between groups
    for parent, children in parent_to_children.items():
        parent_group = old_name_to_group[parent]
        for child in children:
            child_group = old_name_to_group[child]
            if parent_group != child_group:
                if parent_group not in grouped_by_memory[child_group].dependencies:
                    grouped_by_memory[child_group].dependencies.append(parent_group)

    return list(grouped_by_memory.values())
