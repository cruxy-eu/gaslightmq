//! The files that a world names, as a store hands them out.

use std::collections::BTreeMap;

use bytes::Bytes;
use gaslightmq_virtual_log::FilePath;

/// The bytes of files of a workspace, by the path that a world names each with.
///
/// A [store of worlds](crate::WorldStore) hands them out, and [reading a world](crate::WorldDefinition::read)
/// takes its templates, its schemas and its data files from here.
/// A path that it does not hold is a file that is not there.
///
/// ```
/// use gaslightmq_virtual_log::FilePath;
/// use gaslightmq_world::WorldFiles;
///
/// let order = FilePath::new("templates/order.json");
/// let files = WorldFiles::new().with(order.clone(), r#"{"id": "order-{{seq}}"}"#);
///
/// assert_eq!(files.get(&order).map(|bytes| bytes.len()), Some(23));
/// assert_eq!(files.get(&FilePath::new("templates/payment.json")), None);
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorldFiles(BTreeMap<FilePath, Bytes>);

impl WorldFiles {
    /// No file.
    pub fn new() -> Self {
        Self::default()
    }

    /// The same files, and that one under that path, in place of a file of the same path.
    #[must_use]
    pub fn with(mut self, path: FilePath, bytes: impl Into<Bytes>) -> Self {
        self.insert(path, bytes);
        self
    }

    /// Holds that file under that path, in place of a file of the same path.
    pub fn insert(&mut self, path: FilePath, bytes: impl Into<Bytes>) {
        self.0.insert(path, bytes.into());
    }

    /// The bytes of the file of that path, or `None` when there is no such file.
    pub fn get(&self, path: &FilePath) -> Option<&Bytes> {
        self.0.get(path)
    }

    /// Every file, in the order of their paths.
    pub fn iter(&self) -> impl Iterator<Item = (&FilePath, &Bytes)> {
        self.0.iter()
    }
}

impl FromIterator<(FilePath, Bytes)> for WorldFiles {
    fn from_iter<I: IntoIterator<Item = (FilePath, Bytes)>>(files: I) -> Self {
        Self(files.into_iter().collect())
    }
}
