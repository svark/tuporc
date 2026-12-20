use std::collections::{hash_map::Entry, HashMap, HashSet};

#[derive(Debug, Default)]
pub(crate) struct BuildGraph {
    indices: HashMap<i64, usize>,
    nodes: Vec<Vertex>,
    order: Vec<usize>,
}

#[derive(Debug)]
struct Vertex {
    id: i64,
    outgoing: Vec<u32>,
    has_incoming: bool,
}

impl Vertex {
    fn outgoing_indices(&self) -> impl Iterator<Item = usize> + '_ {
        self.outgoing.iter().map(|&index| index as usize)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Visit {
    Unseen,
    Visiting,
    Done,
}

impl BuildGraph {
    fn index(&mut self, id: i64) -> usize {
        *self.indices.entry(id).or_insert_with(|| {
            let index = self.nodes.len();
            self.nodes.push(Vertex {
                id,
                outgoing: Vec::new(),
                has_incoming: false,
            });
            index
        })
    }

    pub(crate) fn add_edge(&mut self, from: i64, to: i64) {
        let from = self.index(from);
        let to = self.index(to);
        self.link(from, to);
    }

    fn link(&mut self, from: usize, to: usize) {
        self.nodes[to].has_incoming = true;
        self.nodes[from]
            .outgoing
            .push(u32::try_from(to).expect("too many build graph nodes"));
    }

    pub(crate) fn sort(&mut self) -> Result<(), Vec<i64>> {
        let mut visit = vec![Visit::Unseen; self.nodes.len()];
        let mut stack = Vec::new();
        self.order.clear();
        self.order.reserve(self.nodes.len());
        for root in 0..self.nodes.len() {
            if visit[root] != Visit::Unseen {
                continue;
            }
            visit[root] = Visit::Visiting;
            stack.push((root, self.nodes[root].outgoing_indices()));
            while let Some((node, outgoing)) = stack.last_mut() {
                match outgoing.next() {
                    Some(next) => match visit[next] {
                        Visit::Unseen => {
                            visit[next] = Visit::Visiting;
                            stack.push((next, self.nodes[next].outgoing_indices()));
                        }
                        Visit::Visiting => {
                            let cycle = stack
                                .iter()
                                .skip_while(|(index, _)| *index != next)
                                .map(|(index, _)| self.nodes[*index].id)
                                .chain(std::iter::once(self.nodes[next].id))
                                .collect();
                            return Err(cycle);
                        }
                        Visit::Done => (),
                    },
                    None => {
                        visit[*node] = Visit::Done;
                        self.order.push(*node);
                        stack.pop();
                    }
                }
            }
        }
        self.order.reverse();
        Ok(())
    }

    // Used only to replay observations when the bulk graph contains a cycle.
    pub(crate) fn try_add_edge(&mut self, from: i64, to: i64) -> Result<(), Vec<i64>> {
        let from = self.index(from);
        let to = self.index(to);
        if from != to && (!self.nodes[from].has_incoming || self.nodes[to].outgoing.is_empty()) {
            self.link(from, to);
            return Ok(());
        }
        let mut parents = HashMap::from([(to, to)]);
        let mut pending = vec![to];
        while let Some(mut node) = pending.pop() {
            if node == from {
                let mut cycle = vec![self.nodes[to].id, self.nodes[from].id];
                while node != to {
                    node = parents[&node];
                    cycle.push(self.nodes[node].id);
                }
                cycle.reverse();
                return Err(cycle);
            }
            for next in self.nodes[node].outgoing_indices() {
                if let Entry::Vacant(parent) = parents.entry(next) {
                    parent.insert(node);
                    pending.push(next);
                }
            }
        }
        self.link(from, to);
        Ok(())
    }

    pub(crate) fn descendants(&self, id: i64) -> impl Iterator<Item = i64> + '_ {
        let mut pending = Vec::new();
        let mut seen = HashSet::new();
        if let Some(&node) = self.indices.get(&id) {
            seen.insert(node);
            pending.extend(
                self.nodes[node]
                    .outgoing_indices()
                    .filter(|&next| seen.insert(next)),
            );
        }
        std::iter::from_fn(move || {
            let node = pending.pop()?;
            pending.extend(
                self.nodes[node]
                    .outgoing_indices()
                    .filter(|&next| seen.insert(next)),
            );
            Some(self.nodes[node].id)
        })
    }

    pub(crate) fn prerequisites(&self, mut targets: HashSet<i64>) -> HashSet<i64> {
        let mut requested = vec![false; self.nodes.len()];
        for target in &targets {
            if let Some(&node) = self.indices.get(target) {
                requested[node] = true;
            }
        }
        for &node in self.order.iter().rev() {
            let vertex = &self.nodes[node];
            if !requested[node] && vertex.outgoing_indices().any(|next| requested[next]) {
                requested[node] = true;
                targets.insert(vertex.id);
            }
        }
        targets
    }

    pub(crate) fn rule_batches(&self, rules: impl Iterator<Item = i64>) -> HashMap<i64, usize> {
        let mut batches: HashMap<_, _> = rules.map(|id| (id, 0)).collect();
        if batches.len() < 2 {
            return batches;
        }

        // Paths through files and unselected rules carry the current batch forward.
        let mut levels = vec![0; self.nodes.len()];
        for &node in &self.order {
            let vertex = &self.nodes[node];
            let mut level = levels[node];
            if let Some(batch) = batches.get_mut(&vertex.id) {
                *batch = level;
                level += 1;
            }
            for next in vertex.outgoing_indices() {
                levels[next] = levels[next].max(level);
            }
        }
        batches
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batches_respect_transitive_dependencies_and_group_independent_rules() {
        let mut graph = BuildGraph::default();
        for (from, to) in [(1, 2), (1, 2), (2, 3), (3, 4), (5, 4), (4, 6)] {
            graph.add_edge(from, to);
        }
        graph.sort().unwrap();
        assert_eq!(
            graph.rule_batches([1, 4, 5, 6, 7].into_iter()),
            HashMap::from([(1, 0), (4, 1), (5, 0), (6, 2), (7, 0)])
        );
        assert_eq!(
            graph.prerequisites(HashSet::from([4, 7])),
            HashSet::from([1, 2, 3, 4, 5, 7])
        );
    }

    #[test]
    fn cycle_contains_only_the_closed_path() {
        let mut graph = BuildGraph::default();
        graph.add_edge(1, 2);
        graph.add_edge(2, 3);
        assert_eq!(graph.try_add_edge(3, 2), Err(vec![2, 3, 2]));
        graph.sort().unwrap();
        graph.add_edge(3, 2);
        assert_eq!(graph.sort(), Err(vec![2, 3, 2]));
        assert_eq!(graph.try_add_edge(4, 4), Err(vec![4, 4]));
    }
}
