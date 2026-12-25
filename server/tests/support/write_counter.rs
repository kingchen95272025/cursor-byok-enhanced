//! Counts simulated side-effecting tool writes by unique id so tests can assert
//! that cancelled or resumed Runs never replay an operation twice.
#![allow(dead_code)]

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriteRecord {
    pub scope: String,
    pub id: String,
}

#[derive(Clone, Default)]
pub struct WriteCounter {
    writes: Arc<Mutex<Vec<WriteRecord>>>,
}

impl WriteCounter {
    /// Records one simulated side effect; `id` is the unique operation marker
    /// (for example `u-001` or the tool call id).
    pub fn record(&self, scope: &str, id: &str) {
        self.writes.lock().unwrap().push(WriteRecord {
            scope: scope.into(),
            id: id.into(),
        });
    }

    pub fn records(&self) -> Vec<WriteRecord> {
        self.writes.lock().unwrap().clone()
    }

    pub fn count(&self, scope: &str, id: &str) -> usize {
        self.records()
            .into_iter()
            .filter(|record| record.scope == scope && record.id == id)
            .count()
    }

    pub fn counts_by_id(&self, scope: &str) -> BTreeMap<String, usize> {
        let mut counts = BTreeMap::new();
        for record in self.records() {
            if record.scope == scope {
                *counts.entry(record.id).or_insert(0) += 1;
            }
        }
        counts
    }

    pub fn assert_once(&self, scope: &str, id: &str) {
        assert_eq!(
            self.count(scope, id),
            1,
            "expected exactly one simulated write for {scope}/{id}"
        );
    }

    /// Asserts the scope contains exactly these ids, each written once — the
    /// "no lost, duplicated or cross-session writes" check in the issue #62 P0
    /// messages-and-tools matrix.
    pub fn assert_all_once(&self, scope: &str, expected: &[&str]) {
        let counts = self.counts_by_id(scope);
        let expected: BTreeMap<String, usize> = expected
            .iter()
            .map(|id| ((*id).to_string(), 1usize))
            .collect();
        assert_eq!(
            counts, expected,
            "each simulated write must happen exactly once"
        );
    }
}
