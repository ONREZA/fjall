// Copyright (c) 2026-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::UserKey;

/// A compact user-key boundary. Exclusive prefix starts fence future suffixes
/// without allocating a padded maximum key or separating same-key versions.
#[derive(Clone, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) struct PartitionCut {
    key: UserKey,
    inclusive: bool,
}

impl PartitionCut {
    pub(crate) fn before(key: UserKey) -> Self {
        Self {
            key,
            inclusive: false,
        }
    }

    pub(crate) fn after(key: UserKey) -> Self {
        Self {
            key,
            inclusive: true,
        }
    }

    pub(crate) fn crossed_by(&self, key: &[u8]) -> bool {
        if self.inclusive {
            self.key.as_ref() < key
        } else {
            self.key.as_ref() <= key
        }
    }
}
