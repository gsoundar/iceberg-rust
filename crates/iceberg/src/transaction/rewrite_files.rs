// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use uuid::Uuid;

use crate::error::Result;
use crate::spec::{DataFile, ManifestEntry, ManifestFile, ManifestStatus, Operation};
use crate::table::Table;
use crate::transaction::snapshot::{
    DefaultManifestProcess, SnapshotProduceOperation, SnapshotProducer,
};
use crate::transaction::{ActionCommit, TransactionAction};

/// RewriteFilesAction replaces existing data and delete files with new ones.
/// Delete files are represented as DataFile with appropriate DataContentType.
pub struct RewriteFilesAction {
    commit_uuid: Option<Uuid>,
    key_metadata: Option<Vec<u8>>,
    snapshot_properties: HashMap<String, String>,
    data_files_to_replace: HashSet<DataFile>,
    delete_files_to_replace: HashSet<DataFile>,
    data_files_to_add: HashSet<DataFile>,
    delete_files_to_add: HashSet<DataFile>,
}

impl RewriteFilesAction {
    /// Creates a new RewriteFilesAction with empty file sets.
    pub fn new() -> Self {
        Self {
            commit_uuid: None,
            key_metadata: None,
            snapshot_properties: HashMap::default(),
            data_files_to_replace: HashSet::new(),
            delete_files_to_replace: HashSet::new(),
            data_files_to_add: HashSet::new(),
            delete_files_to_add: HashSet::new(),
        }
    }

    /// Creates a new RewriteFilesAction with the specified file sets.
    /// 
    /// # Arguments
    /// * `data_files_to_replace` - Data files to be replaced
    /// * `delete_files_to_replace` - Delete files to be replaced  
    /// * `data_files_to_add` - New data files to add
    /// * `delete_files_to_add` - New delete files to add
    pub fn rewrite_files(
        data_files_to_replace: HashSet<DataFile>,
        delete_files_to_replace: HashSet<DataFile>,
        data_files_to_add: HashSet<DataFile>,
        delete_files_to_add: HashSet<DataFile>,
    ) -> Self {
        Self {
            commit_uuid: None,
            key_metadata: None,
            snapshot_properties: HashMap::default(),
            data_files_to_replace,
            delete_files_to_replace,
            data_files_to_add,
            delete_files_to_add,
        }
    }

    /// Sets the commit UUID for this action.
    pub fn with_commit_uuid(mut self, commit_uuid: Uuid) -> Self {
        self.commit_uuid = Some(commit_uuid);
        self
    }

    /// Sets snapshot properties for this action.
    pub fn with_snapshot_properties(mut self, properties: HashMap<String, String>) -> Self {
        self.snapshot_properties = properties;
        self
    }
}

#[async_trait]
impl TransactionAction for RewriteFilesAction {
    async fn commit(self: Arc<Self>, table: &Table) -> Result<ActionCommit> {
        let mut added_data_files: Vec<DataFile> = self.data_files_to_add.iter().cloned().collect();
        // Add delete files to the added files list
        added_data_files.extend(self.delete_files_to_add.iter().cloned());
        
        let snapshot_producer = SnapshotProducer::new(
            table,
            self.commit_uuid.unwrap_or_else(Uuid::now_v7),
            self.key_metadata.clone(),
            self.snapshot_properties.clone(),
            added_data_files,
        );

        snapshot_producer
            .commit(
                RewriteFilesOperation {
                    data_files_to_replace: self.data_files_to_replace.clone(),
                    delete_files_to_replace: self.delete_files_to_replace.clone(),
                    delete_files_to_add: self.delete_files_to_add.clone(),
                },
                DefaultManifestProcess,
            )
            .await
    }
}

#[allow(dead_code)]
struct RewriteFilesOperation {
    data_files_to_replace: HashSet<DataFile>,
    delete_files_to_replace: HashSet<DataFile>,
    delete_files_to_add: HashSet<DataFile>,
}

impl SnapshotProduceOperation for RewriteFilesOperation {
    fn operation(&self) -> Operation {
        Operation::Replace
    }

    async fn delete_entries(
        &self,
        _snapshot_produce: &SnapshotProducer<'_>,
    ) -> Result<Vec<ManifestEntry>> {
        let mut entries = Vec::new();

        // Mark data files for deletion
        for data_file in &self.data_files_to_replace {
            entries.push(ManifestEntry {
                status: ManifestStatus::Deleted,
                snapshot_id: None,
                sequence_number: None,
                file_sequence_number: None,
                data_file: data_file.clone(),
            });
        }

        // Mark delete files for deletion
        for delete_file in &self.delete_files_to_replace {
            entries.push(ManifestEntry {
                status: ManifestStatus::Deleted,
                snapshot_id: None,
                sequence_number: None,
                file_sequence_number: None,
                data_file: delete_file.clone(),
            });
        }

        Ok(entries)
    }

    async fn existing_manifest(
        &self,
        snapshot_produce: &SnapshotProducer<'_>,
    ) -> Result<Vec<ManifestFile>> {
        let Some(snapshot) = snapshot_produce.table.metadata().current_snapshot() else {
            return Ok(vec![]);
        };

        let manifest_list = snapshot
            .load_manifest_list(
                snapshot_produce.table.file_io(),
                &snapshot_produce.table.metadata_ref(),
            )
            .await?;

        Ok(manifest_list
            .entries()
            .iter()
            .filter(|entry| entry.has_added_files() || entry.has_existing_files())
            .cloned()
            .collect())
    }
}
