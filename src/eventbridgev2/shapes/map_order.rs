//! Ordering of Java HashMap's printed string keys, including collision trees.
//! The source checker constructs HashMap(request.size()), then inserts in wire order.
#[derive(Default)]
struct Bucket {
    order: Vec<usize>,
    tree: Option<Tree>,
}
struct Key<'a> {
    hash: u32,
    text: &'a str,
}
#[derive(Default)]
struct Node {
    entry: usize,
    parent: Option<usize>,
    children: [Option<usize>; 2],
    red: bool,
}
struct Tree {
    root: usize,
    nodes: Vec<Node>,
}
impl Tree {
    fn rotate(&mut self, node: usize, direction: usize) {
        let pivot = self.nodes[node].children[1 - direction].unwrap();
        let middle = self.nodes[pivot].children[direction];
        self.nodes[node].children[1 - direction] = middle;
        if let Some(middle) = middle {
            self.nodes[middle].parent = Some(node);
        }
        let parent = self.nodes[node].parent;
        self.nodes[pivot].parent = parent;
        if let Some(parent) = parent {
            let side = usize::from(self.nodes[parent].children[1] == Some(node));
            self.nodes[parent].children[side] = Some(pivot);
        } else {
            self.root = pivot;
        }
        self.nodes[pivot].children[direction] = Some(node);
        self.nodes[node].parent = Some(pivot);
    }
    fn insert(&mut self, entry: usize, keys: &[Key<'_>]) -> Option<usize> {
        let index = self.nodes.len();
        self.nodes.push(Node {
            entry,
            ..Node::default()
        });
        if index == 0 {
            self.root = 0;
            return None;
        }
        let mut parent = self.root;
        loop {
            // HashMap compares signed spread hashes, then String's UTF-16 order.
            let ordering = (keys[entry].hash as i32)
                .cmp(&(keys[self.nodes[parent].entry].hash as i32))
                .then_with(|| {
                    keys[entry]
                        .text
                        .encode_utf16()
                        .cmp(keys[self.nodes[parent].entry].text.encode_utf16())
                });
            let side = usize::from(ordering.is_gt());
            if let Some(child) = self.nodes[parent].children[side] {
                parent = child;
            } else {
                self.nodes[parent].children[side] = Some(index);
                self.nodes[index].parent = Some(parent);
                self.nodes[index].red = true;
                break;
            }
        }
        let mut current = index;
        while let Some(parent) = self.nodes[current].parent {
            if !self.nodes[parent].red {
                break;
            }
            let grandparent = self.nodes[parent].parent.unwrap();
            let side = usize::from(self.nodes[grandparent].children[1] == Some(parent));
            let uncle = self.nodes[grandparent].children[1 - side];
            if uncle.is_some_and(|i| self.nodes[i].red) {
                self.nodes[parent].red = false;
                self.nodes[uncle.unwrap()].red = false;
                self.nodes[grandparent].red = true;
                current = grandparent;
            } else {
                if self.nodes[parent].children[1 - side] == Some(current) {
                    current = parent;
                    self.rotate(current, side);
                }
                let parent = self.nodes[current].parent.unwrap();
                let grandparent = self.nodes[parent].parent.unwrap();
                self.nodes[parent].red = false;
                self.nodes[grandparent].red = true;
                self.rotate(grandparent, 1 - side);
                break;
            }
        }
        self.nodes[self.root].red = false;
        Some(self.nodes[parent].entry)
    }
}
impl Bucket {
    fn root_first(&mut self) {
        let tree = self.tree.as_ref().unwrap();
        let root = tree.nodes[tree.root].entry;
        let position = self.order.iter().position(|i| *i == root).unwrap();
        self.order.remove(position);
        self.order.insert(0, root);
    }
    fn treeify(&mut self, keys: &[Key<'_>]) {
        let mut tree = Tree {
            root: 0,
            nodes: Vec::new(),
        };
        for &index in &self.order {
            tree.insert(index, keys);
        }
        self.tree = Some(tree);
        self.root_first();
    }
    fn insert(&mut self, index: usize, keys: &[Key<'_>]) {
        if let Some(tree) = self.tree.as_mut() {
            let parent = tree.insert(index, keys).unwrap();
            let position = self.order.iter().position(|i| *i == parent).unwrap();
            self.order.insert(position + 1, index);
            self.root_first();
        } else {
            self.order.push(index);
        }
    }
}
fn resize(buckets: Vec<Bucket>, keys: &[Key<'_>]) -> Vec<Bucket> {
    let capacity = buckets.len();
    let mut grown: Vec<_> = (0..capacity * 2).map(|_| Bucket::default()).collect();
    for (slot, bucket) in buckets.into_iter().enumerate() {
        let tree = bucket.tree.is_some();
        // An unsplit tree keeps its existing links and root.
        let split = bucket
            .order
            .iter()
            .any(|i| keys[*i].hash as usize & capacity == 0)
            && bucket
                .order
                .iter()
                .any(|i| keys[*i].hash as usize & capacity != 0);
        if tree && !split {
            let destination = slot + (keys[bucket.order[0]].hash as usize & capacity);
            grown[destination] = bucket;
            continue;
        }
        for index in bucket.order {
            let destination = slot + (keys[index].hash as usize & capacity);
            grown[destination].order.push(index);
        }
        if tree {
            for destination in [slot, slot + capacity] {
                if grown[destination].order.len() > 6 {
                    grown[destination].treeify(keys);
                }
            }
        }
    }
    grown
}
pub(super) fn indices(keys: &[&str]) -> Vec<usize> {
    let keys: Vec<_> = keys
        .iter()
        .map(|text| {
            let hash = text
                .encode_utf16()
                .fold(0u32, |h, c| h.wrapping_mul(31).wrapping_add(u32::from(c)));
            Key {
                hash: hash ^ (hash >> 16),
                text,
            }
        })
        .collect();
    let mut buckets: Vec<_> = (0..keys.len().max(1).next_power_of_two())
        .map(|_| Bucket::default())
        .collect();
    for index in 0..keys.len() {
        let capacity = buckets.len();
        let slot = keys[index].hash as usize & (capacity - 1);
        buckets[slot].insert(index, &keys);
        if buckets[slot].tree.is_none() && buckets[slot].order.len() >= 9 {
            if capacity < 64 {
                buckets = resize(buckets, &keys);
            } else {
                buckets[slot].treeify(&keys);
            }
        }
        if index + 1 > buckets.len() * 3 / 4 {
            buckets = resize(buckets, &keys);
        }
    }
    buckets
        .into_iter()
        .flat_map(|bucket| bucket.order)
        .collect()
}

#[cfg(test)]
mod tests {
    #[test]
    fn java_hash_map_order() {
        let cases: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/eventbridgev2-map-order.json"
        ))
        .unwrap();
        for (number, case) in cases.into_iter().enumerate() {
            let keys: Vec<String> = serde_json::from_str(case["keys"].as_str().unwrap()).unwrap();
            let refs: Vec<_> = keys.iter().map(String::as_str).collect();
            let text = super::indices(&refs)
                .into_iter()
                .map(|i| format!("{}=value", keys[i]))
                .collect::<Vec<_>>()
                .join(", ");
            assert_eq!(format!("{{{text}}}"), case["expected"], "case {number}");
        }
    }
}
